/**
 * Types for coordinated evaluation runs.
 *
 * A coordinated run lets several worker processes (or several workers in one
 * process) evaluate the same item list against one shared round. The scheduling
 * core is store-agnostic: all state is plain JSON-serializable data, and a
 * {@link RunStateStore} owns durability and cross-worker serialization.
 *
 * Item lifecycle:
 *
 * ```text
 * pending ──claim──▶ claimed ──complete──▶ completed (terminal marker)
 *                        │
 *                        └──fail──▶ failed ──claim──▶ claimed ──▶ ...
 * ```
 *
 * A `claimed` item whose lease expires can be claimed by another worker. Every
 * claim carries a fencing token; settlement with a stale token is rejected so a
 * dead worker can never overwrite the new owner's result.
 *
 * @public
 */

export const COORDINATION_STATE_VERSION = 1 as const;

/**
 * Lifecycle status of one evaluation item within a run.
 *
 * - `pending`: never claimed.
 * - `claimed`: owned by a worker while its lease is valid.
 * - `completed`: evaluation succeeded; the marker is skipped on later runs.
 * - `failed`: the last attempt errored; the item stays eligible for retry.
 */
export type EvaluationItemStatus =
  | "pending"
  | "claimed"
  | "completed"
  | "failed";

/**
 * Error details persisted on a failed item.
 *
 * @public
 */
export interface EvaluationErrorInfo {
  name: string;
  message: string;
  stack?: string;
  /** Epoch milliseconds when the error was recorded. */
  at: number;
}

/**
 * Lease held by a worker for one claimed item.
 *
 * The {@link token} is a unique fencing token for this claim. Only the worker
 * presenting the current token may heartbeat, complete, or fail the item.
 *
 * @public
 */
export interface ClaimLease {
  workerId: string;
  token: string;
  claimedAt: number;
  heartbeatAt: number;
  leaseMs: number;
  /** 1-based attempt number, incremented on every (re)claim. */
  attempt: number;
}

/**
 * Persisted state of a single evaluation item.
 *
 * @typeParam TResult - Result type produced by the evaluation task.
 * @public
 */
export interface EvaluationItemState<TResult = unknown> {
  /** Stable item identifier, unique within the run. */
  id: string;
  /** Original position in the item list (used for ordering and file names). */
  index: number;
  status: EvaluationItemStatus;
  /** Total number of claims (including takeovers and retries). */
  attempts: number;
  claim: ClaimLease | null;
  /** Result payload once the item is completed (inline marker). */
  result?: TResult;
  /** Store-specific reference to a durable result artifact (e.g. a file path). */
  resultRef?: string;
  /** Last task error, if any. Cleared on successful completion. */
  error?: EvaluationErrorInfo;
  /**
   * Whether a `failed` item may be claimed again. Set to `false` when the
   * attempt cap is reached; use `requeueFailed` to make it eligible again.
   */
  retryable: boolean;
  /** Earliest epoch ms at which a failed item with backoff may be reclaimed. */
  nextEligibleAt?: number;
  createdAt: number;
  updatedAt: number;
  completedAt?: number;
}

/**
 * Full serializable state of one coordinated evaluation round.
 *
 * @typeParam TResult - Result type produced by the evaluation task.
 * @public
 */
export interface EvaluationRunState<TResult = unknown> {
  version: typeof COORDINATION_STATE_VERSION;
  runId: string;
  createdAt: number;
  updatedAt: number;
  /** Items keyed by stable id. */
  items: Record<string, EvaluationItemState<TResult>>;
  /** Item ids in original list order. */
  order: string[];
}

/**
 * A claim handed to a worker by {@link RunStateStore.claimNext}.
 *
 * @typeParam TResult - Result type of the run.
 * @public
 */
export interface ClaimedEvaluationItem<TResult = unknown> {
  id: string;
  index: number;
  token: string;
  workerId: string;
  attempt: number;
  leaseMs: number;
  /** Epoch ms at which the lease expires unless heartbeated. */
  expiresAt: number;
  /** Current item state after the claim transition. */
  state: EvaluationItemState<TResult>;
}

/**
 * Options for claiming the next eligible item.
 *
 * @public
 */
export interface ClaimNextOptions {
  workerId: string;
  leaseMs: number;
  /** Clock used for lease/backoff decisions (injectable for tests). */
  now: number;
  /**
   * Optional maximum number of attempts per item. When reached after a failure
   * the item becomes non-retryable (dead-letter) instead of being reclaimed.
   */
  maxAttempts?: number;
}

/**
 * Retry policy applied when a claimed task fails.
 *
 * @public
 */
export interface FailurePolicy {
  maxAttempts?: number;
  /** Fixed backoff in ms, or a function of the (1-based) attempt number. */
  retryBackoffMs?: number | ((attempt: number) => number);
}

/**
 * Thrown when a worker settles (heartbeat/complete/fail) an item with a
 * token that is no longer the current claim token. This happens after the
 * lease expired and another worker took the item over. The stale result must
 * be discarded rather than written.
 *
 * @public
 */
export class ClaimLostError extends Error {
  readonly itemId: string;
  readonly token: string;

  constructor(itemId: string, token: string, reason?: string) {
    super(
      `Claim for evaluation item "${itemId}" is no longer held by this worker${
        reason ? `: ${reason}` : ""
      } (token ${token.slice(0, 8)}...)`,
    );
    this.name = "ClaimLostError";
    this.itemId = itemId;
    this.token = token;
  }
}

/**
 * Thrown when the coordination state cannot be read, written, or locked.
 *
 * @public
 */
export class CoordinationError extends Error {
  constructor(message: string, options?: { cause?: unknown }) {
    super(message, options);
    this.name = "CoordinationError";
  }
}
