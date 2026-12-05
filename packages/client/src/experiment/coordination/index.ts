/**
 * Coordinated multi-worker evaluation scheduling.
 *
 * The kernel is environment-neutral (no Node built-ins): it provides the
 * state machine, store abstraction, in-memory store and worker loop. Node
 * process coordination via a durable file store lives in the repository
 * scripts layer (`scripts/eval-coordinator`).
 *
 * @public
 */

export {
  COORDINATION_STATE_VERSION,
  ClaimLostError,
  CoordinationError,
} from "./types.js";
export type {
  ClaimLease,
  ClaimNextOptions,
  ClaimedEvaluationItem,
  EvaluationErrorInfo,
  EvaluationItemState,
  EvaluationItemStatus,
  EvaluationRunState,
  FailurePolicy,
} from "./types.js";

export {
  claimNextInState,
  collectCompletedResults,
  completeInState,
  createRunState,
  failInState,
  findItemByToken,
  isItemClaimable,
  isRunDrained,
  requeueFailedInState,
  renewClaimInState,
} from "./stateMachine.js";
export type { RunItemEntry } from "./stateMachine.js";

export { RunStateStore } from "./store.js";
export { InMemoryRunStateStore } from "./InMemoryRunStateStore.js";

export { runCoordinatedEvaluation, runEvaluationWorker } from "./worker.js";
export type {
  CoordinatedEvaluationResult,
  EvaluationTask,
  EvaluationTaskContext,
  EvaluationWorkerEvent,
  RunCoordinatedEvaluationOptions,
  RunEvaluationWorkerOptions,
  WorkerSummary,
} from "./worker.js";

export { createToken, defaultWorkerId, sleep, toErrorInfo } from "./utils.js";
