/**
 * Pure state transitions for coordinated evaluation runs.
 *
 * These functions contain all scheduling rules and operate on plain
 * {@link EvaluationRunState} objects. Store implementations serialize access
 * (in-process mutex or cross-process file lock) and call these helpers inside
 * their critical section, so the same rules apply to every store backend.
 *
 * @public
 */

import type {
  ClaimNextOptions,
  ClaimedEvaluationItem,
  EvaluationErrorInfo,
  EvaluationItemState,
  EvaluationRunState,
  FailurePolicy,
} from "./types.js";
import { COORDINATION_STATE_VERSION, CoordinationError } from "./types.js";

/** One item descriptor used when initializing a run. */
export interface RunItemEntry {
  id: string;
  index: number;
}

/**
 * Creates the initial run state with every item `pending`.
 *
 * @throws {CoordinationError} when two entries share an id.
 * @public
 */
export function createRunState<TResult = unknown>(
  runId: string,
  entries: RunItemEntry[],
  now: number,
): EvaluationRunState<TResult> {
  const items: Record<string, EvaluationItemState<TResult>> = {};
  const order: string[] = [];

  for (const entry of entries) {
    if (Object.prototype.hasOwnProperty.call(items, entry.id)) {
      throw new CoordinationError(
        `Duplicate evaluation item id in run "${runId}": ${entry.id}`,
      );
    }
    items[entry.id] = {
      id: entry.id,
      index: entry.index,
      status: "pending",
      attempts: 0,
      claim: null,
      retryable: true,
      createdAt: now,
      updatedAt: now,
    };
    order.push(entry.id);
  }

  return {
    version: COORDINATION_STATE_VERSION,
    runId,
    createdAt: now,
    updatedAt: now,
    items,
    order,
  };
}

/**
 * Determines whether an item can currently be claimed.
 *
 * Eligible items are:
 * - `pending` items;
 * - `failed` items that are still retryable, past their backoff, and under the
 *   optional attempt cap;
 * - `claimed` items whose lease has expired (worker lost connection / died).
 *
 * `completed` items are never eligible: they are the completion markers that
 * make resumed runs skip already-finished data.
 *
 * @public
 */
export function isItemClaimable<TResult>(
  item: EvaluationItemState<TResult>,
  now: number,
  maxAttempts?: number,
): boolean {
  switch (item.status) {
    case "completed":
      return false;
    case "pending":
      return true;
    case "claimed":
      return (
        item.claim !== null &&
        item.claim.heartbeatAt + item.claim.leaseMs <= now
      );
    case "failed": {
      if (!item.retryable) {
        return false;
      }
      if (maxAttempts !== undefined && item.attempts >= maxAttempts) {
        return false;
      }
      if (item.nextEligibleAt !== undefined && item.nextEligibleAt > now) {
        return false;
      }
      return true;
    }
    default:
      return false;
  }
}

/**
 * Finds the first claimable item in original order and assigns a fresh lease.
 *
 * The state object is mutated in place (the caller holds the store lock).
 * Returns the claim descriptor, or `null` when nothing is eligible.
 *
 * @public
 */
export function claimNextInState<TResult>(
  state: EvaluationRunState<TResult>,
  options: ClaimNextOptions & { token: string },
): ClaimedEvaluationItem<TResult> | null {
  const { workerId, leaseMs, now, maxAttempts, token } = options;

  for (const id of state.order) {
    const item = state.items[id];
    if (!isItemClaimable(item, now, maxAttempts)) {
      continue;
    }

    const attempt = item.attempts + 1;
    item.status = "claimed";
    item.attempts = attempt;
    item.claim = {
      workerId,
      token,
      claimedAt: now,
      heartbeatAt: now,
      leaseMs,
      attempt,
    };
    item.nextEligibleAt = undefined;
    item.updatedAt = now;
    state.updatedAt = now;

    return {
      id: item.id,
      index: item.index,
      token,
      workerId,
      attempt,
      leaseMs,
      expiresAt: now + leaseMs,
      state: item,
    };
  }

  return null;
}

/**
 * Finds the item currently holding the given claim token.
 *
 * @public
 */
export function findItemByToken<TResult>(
  state: EvaluationRunState<TResult>,
  token: string,
): EvaluationItemState<TResult> | null {
  for (const id of state.order) {
    const item = state.items[id];
    if (item.claim?.token === token) {
      return item;
    }
  }
  return null;
}

/**
 * Renews a claim lease (heartbeat).
 *
 * @returns `true` when the token still owns the claim; `false` when the claim
 * was taken over or no longer exists.
 * @public
 */
export function renewClaimInState<TResult>(
  state: EvaluationRunState<TResult>,
  token: string,
  now: number,
): { ok: boolean; itemId?: string } {
  const item = findItemByToken(state, token);
  if (!item || item.status !== "claimed" || !item.claim) {
    return { ok: false };
  }
  item.claim.heartbeatAt = now;
  item.updatedAt = now;
  state.updatedAt = now;
  return { ok: true, itemId: item.id };
}

/**
 * Marks an item completed with its result, fence-checked by token.
 *
 * @returns The updated item, or `null` when the token is no longer current
 * (the lease expired and another worker took the item over).
 * @public
 */
export function completeInState<TResult>(
  state: EvaluationRunState<TResult>,
  token: string,
  result: TResult,
  now: number,
): EvaluationItemState<TResult> | null {
  const item = findItemByToken(state, token);
  if (!item || item.status !== "claimed" || !item.claim) {
    return null;
  }

  item.status = "completed";
  item.claim = null;
  item.result = result;
  item.error = undefined;
  item.nextEligibleAt = undefined;
  item.retryable = true;
  item.completedAt = now;
  item.updatedAt = now;
  state.updatedAt = now;
  return item;
}

/**
 * Records a failed attempt and releases the claim so the item can be retried.
 *
 * The item stays `failed` (never `completed`) and is claimable again unless
 * the attempt cap is reached or a backoff delay applies.
 *
 * @returns The updated item, or `null` when the token is no longer current.
 * @public
 */
export function failInState<TResult>(
  state: EvaluationRunState<TResult>,
  token: string,
  error: EvaluationErrorInfo,
  now: number,
  policy: FailurePolicy = {},
): EvaluationItemState<TResult> | null {
  const item = findItemByToken(state, token);
  if (!item || item.status !== "claimed" || !item.claim) {
    return null;
  }

  item.status = "failed";
  item.claim = null;
  item.error = error;
  item.updatedAt = now;
  state.updatedAt = now;

  const backoff =
    typeof policy.retryBackoffMs === "function"
      ? policy.retryBackoffMs(item.attempts)
      : (policy.retryBackoffMs ?? 0);
  if (backoff > 0) {
    item.nextEligibleAt = now + backoff;
  } else {
    item.nextEligibleAt = undefined;
  }

  if (policy.maxAttempts !== undefined && item.attempts >= policy.maxAttempts) {
    item.retryable = false;
  } else {
    item.retryable = true;
  }

  return item;
}

/**
 * Requeues failed items so an operator (or a later nightly run) can retry
 * them immediately. Completed items are untouched.
 *
 * @returns The ids that were requeued.
 * @public
 */
export function requeueFailedInState<TResult>(
  state: EvaluationRunState<TResult>,
  ids?: string[],
  now: number = Date.now(),
): string[] {
  const selected = new Set(ids ?? state.order);
  const requeued: string[] = [];

  for (const id of state.order) {
    const item = state.items[id];
    if (item.status !== "failed" || !selected.has(id)) {
      continue;
    }
    item.status = "pending";
    item.claim = null;
    item.retryable = true;
    item.nextEligibleAt = undefined;
    item.attempts = 0;
    item.updatedAt = now;
    requeued.push(id);
  }

  if (requeued.length > 0) {
    state.updatedAt = now;
  }
  return requeued;
}

/**
 * Whether the run has no outstanding work: every item is completed or is a
 * non-retryable dead-letter. Retryable failures (including backoff waiting)
 * and active/expired claims keep the run open so workers keep polling for
 * retries and takeovers.
 *
 * @public
 */
export function isRunDrained<TResult>(
  state: EvaluationRunState<TResult>,
): boolean {
  return state.order.every((id) => {
    const item = state.items[id];
    return (
      item.status === "completed" ||
      (item.status === "failed" && !item.retryable)
    );
  });
}

/**
 * Returns completed items in original order with their inline results.
 *
 * This is the resume path: a later run reads these markers instead of
 * re-querying or re-evaluating finished data.
 *
 * @public
 */
export function collectCompletedResults<TResult>(
  state: EvaluationRunState<TResult>,
): Array<{ id: string; index: number; result: TResult; resultRef?: string }> {
  return state.order
    .map((id) => state.items[id])
    .filter(
      (item): item is EvaluationItemState<TResult> & { result: TResult } =>
        item.status === "completed" && item.result !== undefined,
    )
    .map((item) => ({
      id: item.id,
      index: item.index,
      result: item.result,
      resultRef: item.resultRef,
    }));
}
