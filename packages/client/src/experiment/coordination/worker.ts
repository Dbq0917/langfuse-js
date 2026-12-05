/**
 * Worker loop and high-level entry point for coordinated evaluations.
 *
 * `runEvaluationWorker` runs one worker process/instance against a
 * {@link RunStateStore}: it repeatedly claims the next eligible item, runs the
 * evaluation task, heartbeats the lease while the task is in flight, and
 * settles the claim with a fenced completion or failure. Several workers
 * (separate processes sharing a file store, or several instances sharing an
 * in-memory store) partition the same round without duplicates.
 *
 * `runCoordinatedEvaluation` is the convenient single-call API. Without a
 * shared store it uses a fresh in-memory store and runs one worker: the
 * original single-process behavior (every item evaluated once by this
 * process), with no coordination files.
 *
 * @public
 */

import { InMemoryRunStateStore } from "./InMemoryRunStateStore.js";
import { isRunDrained } from "./stateMachine.js";
import { RunStateStore } from "./store.js";
import { ClaimLostError } from "./types.js";
import type { FailurePolicy, ClaimedEvaluationItem } from "./types.js";
import { createToken, defaultWorkerId, sleep, toErrorInfo } from "./utils.js";

/**
 * Context passed to an evaluation task for one claimed item.
 *
 * @typeParam TItem - Input item type.
 * @public
 */
export interface EvaluationTaskContext<TItem> {
  item: TItem;
  /** Original position of the item in the list. */
  index: number;
  /** Stable item id used in the coordination state. */
  id: string;
  /** 1-based attempt number for this item. */
  attempt: number;
  /** Aborted when the worker's shutdown signal fires. */
  signal: AbortSignal;
  /** Id of the worker currently owning the claim. */
  workerId: string;
}

/**
 * Function that evaluates one data item and returns its result.
 *
 * @typeParam TItem - Input item type.
 * @typeParam TResult - Result type.
 * @public
 */
export type EvaluationTask<TItem, TResult> = (
  context: EvaluationTaskContext<TItem>,
) => Promise<TResult>;

/**
 * Events emitted while a worker runs. Useful for logging and tests.
 *
 * @public
 */
export type EvaluationWorkerEvent =
  | {
      type: "worker-start";
      workerId: string;
      runId: string;
      concurrency: number;
    }
  | {
      type: "claim";
      workerId: string;
      runId: string;
      id: string;
      index: number;
      attempt: number;
    }
  | { type: "complete"; workerId: string; id: string; attempt: number }
  | {
      type: "failure";
      workerId: string;
      id: string;
      attempt: number;
      error: string;
      retryable: boolean;
      nextEligibleAt?: number;
    }
  | {
      type: "claim-lost";
      workerId: string;
      id: string;
      phase: "heartbeat" | "complete" | "fail";
    }
  | {
      type: "error";
      workerId: string;
      phase: "claim" | "snapshot" | "heartbeat";
      message: string;
    }
  | { type: "drain"; workerId: string };

/**
 * Counters for one worker invocation.
 *
 * @public
 */
export interface WorkerSummary {
  workerId: string;
  /** Items claimed by this worker. */
  claims: number;
  /** Items successfully completed and settled by this worker. */
  completed: number;
  /** Task attempts that threw and were recorded as failures. */
  failedAttempts: number;
  /** Settlements rejected because the claim token was stale (takeover). */
  claimLost: number;
  /** Unexpected store errors encountered while claiming/snapshotting. */
  storeErrors: number;
  /** True when the worker exited because its abort signal fired. */
  stoppedBySignal: boolean;
}

/**
 * Options for {@link runEvaluationWorker}.
 *
 * @typeParam TItem - Input item type.
 * @typeParam TResult - Result type.
 * @public
 */
export interface RunEvaluationWorkerOptions<TItem, TResult>
  extends FailurePolicy {
  /** Store backing the shared round (memory or file-backed). */
  store: RunStateStore<TResult>;
  /** Full item list; `index` aligns with the claim's index. */
  items: TItem[];
  /** Evaluation function for one item. */
  task: EvaluationTask<TItem, TResult>;
  /** Stable round id; all workers of one round must pass the same id. */
  runId?: string;
  /** Worker identity for leases/events; defaults to a generated unique id. */
  workerId?: string;
  /** Maps an item to its stable id; defaults to the string index. */
  getItemId?: (item: TItem, index: number) => string;
  /** Concurrent claim/process slots inside this worker process. Default 1. */
  concurrency?: number;
  /** Lease duration in ms. Default 30000. */
  leaseMs?: number;
  /** Heartbeat interval in ms. Defaults to one third of `leaseMs` (min 250). */
  heartbeatIntervalMs?: number;
  /** Polling interval when no item is claimable. Default 50. */
  idlePollIntervalMs?: number;
  /** Injectable clock (epoch ms). Defaults to `Date.now`. */
  now?: () => number;
  /** Event callback for observability/tests. */
  onEvent?: (event: EvaluationWorkerEvent) => void;
  /** Abort signal for graceful shutdown (stops new claims after current items). */
  signal?: AbortSignal;
  /**
   * Whether to initialize the store run from `items` before looping. Default
   * `true`. Set false when the run was initialized elsewhere.
   */
  initialize?: boolean;
}

/**
 * Runs one worker until the round is drained or `signal` aborts.
 *
 * The worker keeps polling while other workers hold valid claims or failed
 * items wait out their backoff, so a surviving worker picks up leases that
 * expired when another worker's connection dropped.
 *
 * @public
 */
export async function runEvaluationWorker<TItem, TResult>(
  options: RunEvaluationWorkerOptions<TItem, TResult>,
): Promise<WorkerSummary> {
  const now = options.now ?? Date.now;
  const workerId = options.workerId ?? defaultWorkerId();
  const runId =
    options.runId ?? `coordinated-eval-${createToken().slice(0, 12)}`;
  const concurrency = Math.max(1, Math.floor(options.concurrency ?? 1));
  const leaseMs = options.leaseMs ?? 30_000;
  const heartbeatIntervalMs =
    options.heartbeatIntervalMs ?? Math.max(250, Math.floor(leaseMs / 3));
  const idlePollIntervalMs = options.idlePollIntervalMs ?? 50;
  const emit = options.onEvent ?? (() => {});

  const summary: WorkerSummary = {
    workerId,
    claims: 0,
    completed: 0,
    failedAttempts: 0,
    claimLost: 0,
    storeErrors: 0,
    stoppedBySignal: false,
  };

  const entries = options.items.map((item, index) => ({
    id: options.getItemId ? options.getItemId(item, index) : String(index),
    index,
  }));

  if (options.initialize !== false) {
    await options.store.initialize(runId, entries, now());
  }

  emit({ type: "worker-start", workerId, runId, concurrency });

  const reportClaimLost = (
    claim: ClaimedEvaluationItem<TResult>,
    phase: "heartbeat" | "complete" | "fail",
  ): void => {
    summary.claimLost += 1;
    emit({ type: "claim-lost", workerId, id: claim.id, phase });
  };

  const processClaim = async (
    claim: ClaimedEvaluationItem<TResult>,
  ): Promise<void> => {
    summary.claims += 1;
    emit({
      type: "claim",
      workerId,
      runId,
      id: claim.id,
      index: claim.index,
      attempt: claim.attempt,
    });

    const item = options.items[claim.index];
    const taskController = new AbortController();
    const abortTask = (): void => taskController.abort();
    options.signal?.addEventListener("abort", abortTask, { once: true });

    const heartbeatTimer: ReturnType<typeof setInterval> | null = setInterval(
      () => {
        void options.store
          .heartbeat(claim.token, now())
          .then(() => undefined)
          .catch((error: unknown) => {
            if (error instanceof ClaimLostError) {
              reportClaimLost(claim, "heartbeat");
              if (heartbeatTimer !== null) {
                clearInterval(heartbeatTimer);
              }
            } else {
              summary.storeErrors += 1;
              emit({
                type: "error",
                workerId,
                phase: "heartbeat",
                message: error instanceof Error ? error.message : String(error),
              });
            }
          });
      },
      heartbeatIntervalMs,
    );

    try {
      const result = await options.task({
        item,
        index: claim.index,
        id: claim.id,
        attempt: claim.attempt,
        signal: taskController.signal,
        workerId,
      });

      try {
        await options.store.complete(claim.token, result, now());
        summary.completed += 1;
        emit({
          type: "complete",
          workerId,
          id: claim.id,
          attempt: claim.attempt,
        });
      } catch (error) {
        if (error instanceof ClaimLostError) {
          reportClaimLost(claim, "complete");
        } else {
          throw error;
        }
      }
    } catch (taskError) {
      const errorInfo = toErrorInfo(taskError, now());
      try {
        const updated = await options.store.fail(
          claim.token,
          errorInfo,
          now(),
          {
            maxAttempts: options.maxAttempts,
            retryBackoffMs: options.retryBackoffMs,
          },
        );
        summary.failedAttempts += 1;
        emit({
          type: "failure",
          workerId,
          id: claim.id,
          attempt: claim.attempt,
          error: errorInfo.message,
          retryable: updated.retryable,
          nextEligibleAt: updated.nextEligibleAt,
        });
      } catch (error) {
        if (error instanceof ClaimLostError) {
          reportClaimLost(claim, "fail");
        } else {
          throw error;
        }
      }
    } finally {
      if (heartbeatTimer !== null) {
        clearInterval(heartbeatTimer);
      }
      options.signal?.removeEventListener("abort", abortTask);
    }
  };

  const slotLoop = async (): Promise<void> => {
    while (!options.signal?.aborted) {
      let claim: ClaimedEvaluationItem<TResult> | null;
      try {
        claim = await options.store.claimNext({
          workerId,
          leaseMs,
          now: now(),
          maxAttempts: options.maxAttempts,
        });
      } catch (error) {
        summary.storeErrors += 1;
        emit({
          type: "error",
          workerId,
          phase: "claim",
          message: error instanceof Error ? error.message : String(error),
        });
        await sleep(idlePollIntervalMs);
        continue;
      }

      if (!claim) {
        try {
          const state = await options.store.snapshot();
          if (isRunDrained(state)) {
            emit({ type: "drain", workerId });
            return;
          }
        } catch (error) {
          summary.storeErrors += 1;
          emit({
            type: "error",
            workerId,
            phase: "snapshot",
            message: error instanceof Error ? error.message : String(error),
          });
        }
        await sleep(idlePollIntervalMs);
        continue;
      }

      await processClaim(claim);
    }

    summary.stoppedBySignal = true;
  };

  await Promise.all(Array.from({ length: concurrency }, () => slotLoop()));

  return summary;
}

/**
 * Options for {@link runCoordinatedEvaluation}.
 *
 * @typeParam TItem - Input item type.
 * @typeParam TResult - Result type.
 * @public
 */
export interface RunCoordinatedEvaluationOptions<TItem, TResult>
  extends Omit<RunEvaluationWorkerOptions<TItem, TResult>, "store"> {
  /**
   * Shared store. When omitted a fresh in-memory store is used, which gives
   * the original single-process behavior: one worker evaluates every item in
   * this process with no shared markers or lock files.
   */
  store?: RunStateStore<TResult>;
}

/**
 * Result of {@link runCoordinatedEvaluation}.
 *
 * @typeParam TResult - Result type.
 * @public
 */
export interface CoordinatedEvaluationResult<TResult> {
  runId: string;
  workerId: string;
  summary: WorkerSummary;
  /** Completed items in original list order. Failed/taken-over-lost items omitted. */
  results: Array<{ id: string; index: number; result: TResult }>;
  /** The store used; inspect `snapshot()` for markers, errors and attempts. */
  store: RunStateStore<TResult>;
}

/**
 * Runs an evaluation round with coordinated scheduling.
 *
 * With no `store` (and no external coordination), this is the unchanged
 * single-process model: one worker processes the whole item list and returns
 * the completed results in input order. Pass a shared {@link RunStateStore}
 * (for example the Node file store) and run several processes with the same
 * `runId`/store to get partitioned claims, lease takeover, completion
 * markers and retryable failures.
 *
 * @public
 */
export async function runCoordinatedEvaluation<TItem, TResult>(
  options: RunCoordinatedEvaluationOptions<TItem, TResult>,
): Promise<CoordinatedEvaluationResult<TResult>> {
  const store = options.store ?? new InMemoryRunStateStore<TResult>();
  const runId =
    options.runId ??
    `coordinated-eval-${Date.now().toString(36)}-${createToken().slice(0, 8)}`;

  const summary = await runEvaluationWorker<TItem, TResult>({
    ...options,
    store,
    runId,
  });

  const completed = await store.completedResults();
  return {
    runId,
    workerId: summary.workerId,
    summary,
    results: completed.map((entry) => ({
      id: entry.id,
      index: entry.index,
      result: entry.result,
    })),
    store,
  };
}
