/**
 * In-process {@link RunStateStore} backed by a plain object with an async
 * mutex.
 *
 * Use this for the original single-process behavior (no coordination
 * configuration), for unit tests, or as a base for custom stores. It does not
 * coordinate separate operating-system processes; use the Node file store from
 * `scripts/eval-coordinator` (or another durable backend) for multi-process
 * workers.
 *
 * @public
 */

import { RunStateStore } from "./store.js";
import type { EvaluationRunState } from "./types.js";

export class InMemoryRunStateStore<
  TResult = unknown,
> extends RunStateStore<TResult> {
  readonly kind = "memory" as const;

  private state: EvaluationRunState<TResult> | null = null;
  private mutexTail: Promise<void> = Promise.resolve();

  protected async readState(): Promise<EvaluationRunState<TResult> | null> {
    return this.state;
  }

  protected async writeState(
    state: EvaluationRunState<TResult>,
  ): Promise<void> {
    this.state = state;
  }

  protected async withLock<T>(task: () => Promise<T>): Promise<T> {
    const previous = this.mutexTail;
    let release!: () => void;
    this.mutexTail = new Promise<void>((resolve) => {
      release = resolve;
    });
    await previous;
    try {
      return await task();
    } finally {
      release();
    }
  }
}
