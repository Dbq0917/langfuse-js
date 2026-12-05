/**
 * Store abstraction for coordinated evaluation runs.
 *
 * `RunStateStore` implements the scheduling operations (initialize, claim,
 * heartbeat, complete, fail, requeue) on top of three backend hooks:
 *
 * - {@link RunStateStore.readState} / {@link RunStateStore.writeState}:
 *   load and durably persist the whole run state;
 * - {@link RunStateStore.withLock}: serialize a critical section across
 *   callers (an in-process mutex for the memory store, a file lock for the
 *   Node file store so separate worker processes coordinate too).
 *
 * All state transitions live in {@link ./stateMachine.js} and run inside the
 * lock, so two workers can never claim the same item or overwrite each
 * other's settlement.
 *
 * @public
 */

import {
  claimNextInState,
  collectCompletedResults,
  completeInState,
  createRunState,
  failInState,
  findItemByToken,
  requeueFailedInState,
  renewClaimInState,
} from "./stateMachine.js";
import { ClaimLostError, CoordinationError } from "./types.js";
import type {
  ClaimNextOptions,
  ClaimedEvaluationItem,
  EvaluationErrorInfo,
  EvaluationItemState,
  EvaluationRunState,
  FailurePolicy,
} from "./types.js";
import { createToken } from "./utils.js";

// Re-exported for convenience so store consumers can import entry types from
// the store module as well.
export type { RunItemEntry } from "./stateMachine.js";

/**
 * A durable backing store for one coordinated evaluation run.
 *
 * @typeParam TResult - Result type produced by evaluation tasks.
 * @public
 */
export abstract class RunStateStore<TResult = unknown> {
  /** Backend kind, used in events/logs (e.g. `"memory"` or `"file"`). */
  abstract readonly kind: string;

  /** Loads the persisted state, or `null` when the run has not been initialized. */
  protected abstract readState(): Promise<EvaluationRunState<TResult> | null>;

  /** Persists the full state atomically (as seen by other workers). */
  protected abstract writeState(
    state: EvaluationRunState<TResult>,
  ): Promise<void>;

  /**
   * Runs `task` while holding the exclusive coordination lock. The lock must
   * serialize both concurrent in-process callers and (for file stores)
   * concurrent worker processes.
   */
  protected abstract withLock<T>(task: () => Promise<T>): Promise<T>;

  /**
   * Optional hook to persist a completed item's result as a separate artifact
   * (for example `results/<item>.json`). The returned reference is stored on
   * the item as `resultRef`. The default keeps the result inline in state.
   */
  protected async writeItemResult(
    _item: EvaluationItemState<TResult>,
    _result: TResult,
  ): Promise<string | undefined> {
    return undefined;
  }

  /**
   * Initializes the run with the given item entries. Idempotent: when state
   * already exists (another worker started first), the existing state is
   * returned and the passed entries are ignored.
   *
   * @public
   */
  async initialize(
    runId: string,
    entries: Array<{ id: string; index: number }>,
    now: number,
  ): Promise<EvaluationRunState<TResult>> {
    return this.withLock(async () => {
      const existing = await this.readState();
      if (existing) {
        return existing;
      }
      const state = createRunState<TResult>(runId, entries, now);
      await this.writeState(state);
      return state;
    });
  }

  /**
   * Atomically claims the next eligible item for `workerId`.
   *
   * Eligibility and takeover rules are documented in
   * {@link ./stateMachine.js#isItemClaimable}. Returns `null` when no item is
   * currently claimable (workers should poll again for backoff retries or
   * lease expiries).
   *
   * @public
   */
  async claimNext(
    options: ClaimNextOptions,
  ): Promise<ClaimedEvaluationItem<TResult> | null> {
    return this.withLock(async () => {
      const state = await this.requireState();
      const claimed = claimNextInState<TResult>(state, {
        ...options,
        token: createToken(),
      });
      if (claimed) {
        await this.writeState(state);
      }
      return claimed;
    });
  }

  /**
   * Renews the lease of a claimed item.
   *
   * @throws {ClaimLostError} when the token no longer owns the claim.
   * @public
   */
  async heartbeat(token: string, now: number): Promise<void> {
    await this.withLock(async () => {
      const state = await this.requireState();
      const result = renewClaimInState(state, token, now);
      if (!result.ok) {
        const item = findItemByToken(state, token);
        throw new ClaimLostError(
          item?.id ?? "<unknown>",
          token,
          "heartbeat token is not the current claim",
        );
      }
      await this.writeState(state);
    });
  }

  /**
   * Completes a claimed item and records its result marker.
   *
   * Fence-checked: a stale token (after lease expiry and takeover) throws
   * {@link ClaimLostError} and never mutates the new owner's state.
   *
   * @public
   */
  async complete(
    token: string,
    result: TResult,
    now: number,
  ): Promise<EvaluationItemState<TResult>> {
    return this.withLock(async () => {
      const state = await this.requireState();
      const item = completeInState<TResult>(state, token, result, now);
      if (!item) {
        const owner = findItemByToken(state, token);
        throw new ClaimLostError(
          owner?.id ?? this.itemIdForStaleToken(state, token),
          token,
          "completion token is not the current claim",
        );
      }
      const resultRef = await this.writeItemResult(item, result);
      if (resultRef) {
        item.resultRef = resultRef;
      }
      await this.writeState(state);
      return item;
    });
  }

  /**
   * Records a failed attempt. The item becomes `failed` (never completed) and
   * remains eligible for retry according to `policy`.
   *
   * @public
   */
  async fail(
    token: string,
    error: EvaluationErrorInfo,
    now: number,
    policy: FailurePolicy = {},
  ): Promise<EvaluationItemState<TResult>> {
    return this.withLock(async () => {
      const state = await this.requireState();
      const item = failInState<TResult>(state, token, error, now, policy);
      if (!item) {
        throw new ClaimLostError(
          this.itemIdForStaleToken(state, token),
          token,
          "failure token is not the current claim",
        );
      }
      await this.writeState(state);
      return item;
    });
  }

  /**
   * Requeues failed items (all when `ids` omitted) for an immediate retry.
   *
   * @returns The requeued item ids.
   * @public
   */
  async requeueFailed(
    ids?: string[],
    now: number = Date.now(),
  ): Promise<string[]> {
    return this.withLock(async () => {
      const state = await this.requireState();
      const requeued = requeueFailedInState(state, ids, now);
      if (requeued.length > 0) {
        await this.writeState(state);
      }
      return requeued;
    });
  }

  /**
   * Returns a consistent snapshot of the full run state.
   *
   * @public
   */
  async snapshot(): Promise<EvaluationRunState<TResult>> {
    return this.withLock(async () => {
      const state = await this.readState();
      if (!state) {
        throw new CoordinationError("Run state is not initialized");
      }
      return state;
    });
  }

  /**
   * Returns completed items in original order with their results. This is the
   * resume/read path used to assemble output after a run or restart.
   *
   * @public
   */
  async completedResults(): Promise<
    Array<{ id: string; index: number; result: TResult; resultRef?: string }>
  > {
    const state = await this.snapshot();
    return collectCompletedResults(state);
  }

  private async requireState(): Promise<EvaluationRunState<TResult>> {
    const state = await this.readState();
    if (!state) {
      throw new CoordinationError(
        "Coordination run is not initialized; call initialize() before claiming items",
      );
    }
    return state;
  }

  private itemIdForStaleToken(
    state: EvaluationRunState<TResult>,
    token: string,
  ): string {
    for (const id of state.order) {
      const item = state.items[id];
      if (item.claim?.token === token) {
        return item.id;
      }
    }
    // The token belonged to a claim that was already settled; report the
    // token prefix so the error is still actionable.
    return `token:${token.slice(0, 8)}`;
  }
}
