import {
  ClaimLostError,
  InMemoryRunStateStore,
  runCoordinatedEvaluation,
  runEvaluationWorker,
} from "@langfuse/client";
import type { EvaluationRunState } from "@langfuse/client";
import { describe, expect, it, vi } from "vitest";

function entries(count: number, prefix = "item-") {
  return Array.from({ length: count }, (_, index) => ({
    id: `${prefix}${index}`,
    index,
  }));
}

function deferred<T>() {
  let resolve!: (value: T | PromiseLike<T>) => void;
  let reject!: (reason?: unknown) => void;
  const promise = new Promise<T>((resolvePromise, rejectPromise) => {
    resolve = resolvePromise;
    reject = rejectPromise;
  });
  return { promise, resolve, reject };
}

describe("coordinated evaluation kernel", () => {
  it("runs the original single-process path when no shared store is configured", async () => {
    const taskCalls: string[] = [];
    const result = await runCoordinatedEvaluation<
      { n: number },
      { doubled: number }
    >({
      items: Array.from({ length: 6 }, (_, n) => ({ n })),
      task: async ({ item }) => {
        taskCalls.push(String(item.n));
        return { doubled: item.n * 2 };
      },
    });

    expect(taskCalls).toEqual(["0", "1", "2", "3", "4", "5"]);
    expect(result.results.map((entry) => entry.result.doubled)).toEqual([
      0, 2, 4, 6, 8, 10,
    ]);
    expect(result.summary.completed).toBe(6);
    expect(result.store).toBeInstanceOf(InMemoryRunStateStore);
  });

  it("partitions one round across two concurrent workers without duplicate work", async () => {
    const store = new InMemoryRunStateStore<string>();
    const calls = new Map<string, number>();
    const items = entries(24);

    const makeTask = (workerTag: string) =>
      vi.fn(async ({ id }: { id: string }) => {
        calls.set(id, (calls.get(id) ?? 0) + 1);
        await new Promise((resolve) => setTimeout(resolve, Math.random() * 4));
        return `done:${id}:by-${workerTag}`;
      });

    const [summaryA, summaryB] = await Promise.all([
      runEvaluationWorker({
        store,
        runId: "shared-round",
        workerId: "worker-A",
        items,
        task: makeTask("A") as never,
        idlePollIntervalMs: 5,
      }),
      runEvaluationWorker({
        store,
        runId: "shared-round",
        workerId: "worker-B",
        items,
        task: makeTask("B") as never,
        idlePollIntervalMs: 5,
      }),
    ]);

    expect(summaryA.completed + summaryB.completed).toBe(24);
    expect(summaryA.claims + summaryB.claims).toBe(24);
    expect(calls.size).toBe(24);
    for (const [id, count] of calls) {
      expect(count, `item ${id} evaluated ${count} times`).toBe(1);
    }
    const completed = await store.completedResults();
    expect(completed).toHaveLength(24);
    expect(new Set(completed.map((entry) => entry.id)).size).toBe(24);
  });

  it("hands each claim to exactly one worker and rejects double claims", async () => {
    const store = new InMemoryRunStateStore<number>();
    await store.initialize("round", entries(5), 0);

    const claims = [];
    for (let i = 0; i < 5; i += 1) {
      claims.push(
        await store.claimNext({ workerId: "w1", leaseMs: 10_000, now: 0 }),
      );
    }
    expect(claims.every((claim) => claim !== null)).toBe(true);
    expect(new Set(claims.map((claim) => claim!.id)).size).toBe(5);
    expect(
      await store.claimNext({ workerId: "w1", leaseMs: 10_000, now: 0 }),
    ).toBeNull();
  });

  it("takes over an expired lease and fences the stale worker's completion", async () => {
    const store = new InMemoryRunStateStore<number>();
    await store.initialize("round", entries(3), 0);

    const first = await store.claimNext({
      workerId: "dead-worker",
      leaseMs: 100,
      now: 0,
    });
    expect(first).not.toBeNull();

    // Lease still valid at t=99.
    expect(
      await store.claimNext({ workerId: "survivor", leaseMs: 100, now: 99 }),
    ).not.toEqual(expect.objectContaining({ id: first!.id }));

    // Lease expired at t=101: survivor takes the same item with a new token.
    const takeover = await store.claimNext({
      workerId: "survivor",
      leaseMs: 100,
      now: 101,
    });
    expect(takeover?.id).toBe(first!.id);
    expect(takeover?.token).not.toBe(first!.token);
    expect(takeover?.attempt).toBe(2);

    // Dead worker's late settlement is rejected and cannot overwrite.
    await expect(store.complete(first!.token, 111, 102)).rejects.toBeInstanceOf(
      ClaimLostError,
    );

    const completed = await store.complete(takeover!.token, 42, 103);
    expect(completed.status).toBe("completed");
    expect(completed.result).toBe(42);

    const state = await store.snapshot();
    expect(state.items[first!.id].result).toBe(42);
    expect(state.items[first!.id].claim).toBeNull();
  });

  it("renews a lease with heartbeat before expiry", async () => {
    const store = new InMemoryRunStateStore<string>();
    await store.initialize("round", entries(1), 0);
    const claim = await store.claimNext({
      workerId: "w1",
      leaseMs: 100,
      now: 0,
    });

    await store.heartbeat(claim!.token, 90);
    // Original expiry 100 pushed to 190.
    expect(
      await store.claimNext({ workerId: "w2", leaseMs: 100, now: 150 }),
    ).toBeNull();
    const takeover = await store.claimNext({
      workerId: "w2",
      leaseMs: 100,
      now: 191,
    });
    expect(takeover?.id).toBe(claim!.id);

    await expect(store.heartbeat(claim!.token, 192)).rejects.toBeInstanceOf(
      ClaimLostError,
    );
  });

  it("keeps a failed item retryable and not completed, then reruns it", async () => {
    const store = new InMemoryRunStateStore<string>();
    await store.initialize("round", entries(2), 0);

    const claim = await store.claimNext({
      workerId: "w1",
      leaseMs: 10_000,
      now: 0,
    });
    await store.fail(
      claim!.token,
      { name: "Error", message: "connection reset", at: 1 },
      1,
      {},
    );

    const afterFailure = await store.snapshot();
    expect(afterFailure.items[claim!.id].status).toBe("failed");
    expect(afterFailure.items[claim!.id].retryable).toBe(true);
    expect(afterFailure.items[claim!.id].claim).toBeNull();
    expect(afterFailure.items[claim!.id].result).toBeUndefined();

    const retry = await store.claimNext({
      workerId: "w2",
      leaseMs: 10_000,
      now: 2,
    });
    expect(retry?.id).toBe(claim!.id);
    expect(retry?.attempt).toBe(2);
    await store.complete(retry!.token, "recovered", 3);

    const finalState = await store.snapshot();
    expect(finalState.items[claim!.id].status).toBe("completed");
    expect(finalState.items[claim!.id].result).toBe("recovered");
  });

  it("retries a flaky task inside the worker loop and emits failure events", async () => {
    const store = new InMemoryRunStateStore<string>();
    const events: string[] = [];
    const taskCalls = new Map<string, number>();

    const summary = await runEvaluationWorker<{ id: string }, string>({
      store,
      runId: "flaky-round",
      workerId: "flaky-worker",
      items: [{ id: "flaky" }, { id: "steady" }],
      getItemId: (item) => item.id,
      idlePollIntervalMs: 5,
      leaseMs: 5_000,
      onEvent: (event) => events.push(event.type),
      task: async ({ id, attempt }) => {
        taskCalls.set(id, (taskCalls.get(id) ?? 0) + 1);
        if (id === "flaky" && attempt === 1) {
          throw new Error("simulated dropped connection");
        }
        return `ok:${id}:attempt-${attempt}`;
      },
    });

    expect(taskCalls.get("flaky")).toBe(2);
    expect(taskCalls.get("steady")).toBe(1);
    expect(summary.completed).toBe(2);
    expect(summary.failedAttempts).toBe(1);
    expect(events).toContain("failure");
    expect(events).toContain("complete");

    const state = await store.snapshot();
    expect(state.items.flaky.status).toBe("completed");
    expect(state.items.flaky.result).toBe("ok:flaky:attempt-2");
    expect(state.items.flaky.error).toBeUndefined();
  });

  it("dead-letters items after maxAttempts and supports explicit requeue", async () => {
    const store = new InMemoryRunStateStore<string>();
    const alwaysFails = vi.fn(async () => {
      throw new Error("permanent bad row");
    });

    const firstRun = await runEvaluationWorker<{ id: string }, string>({
      store,
      runId: "dead-letter-round",
      workerId: "worker",
      items: [{ id: "poison" }],
      getItemId: (item) => item.id,
      task: alwaysFails,
      maxAttempts: 2,
      idlePollIntervalMs: 5,
      leaseMs: 5_000,
    });

    expect(firstRun.failedAttempts).toBe(2);
    let state: EvaluationRunState<string> = await store.snapshot();
    expect(state.items.poison.status).toBe("failed");
    expect(state.items.poison.retryable).toBe(false);

    // Another worker pass must not claim the dead-lettered item.
    const secondPass = await runEvaluationWorker<{ id: string }, string>({
      store,
      runId: "dead-letter-round",
      workerId: "worker-2",
      items: [{ id: "poison" }],
      getItemId: (item) => item.id,
      task: alwaysFails,
      maxAttempts: 2,
      idlePollIntervalMs: 5,
      leaseMs: 5_000,
    });
    expect(secondPass.claims).toBe(0);
    expect(alwaysFails).toHaveBeenCalledTimes(2);

    // Operator requeue makes it runnable again; a healthy task completes it.
    const requeued = await store.requeueFailed();
    expect(requeued).toEqual(["poison"]);
    const recovery = await runEvaluationWorker<{ id: string }, string>({
      store,
      runId: "dead-letter-round",
      workerId: "worker-3",
      items: [{ id: "poison" }],
      getItemId: (item) => item.id,
      task: async () => "fixed",
      idlePollIntervalMs: 5,
      leaseMs: 5_000,
    });
    expect(recovery.completed).toBe(1);
    state = await store.snapshot();
    expect(state.items.poison.status).toBe("completed");
    expect(state.items.poison.result).toBe("fixed");
  });

  it("waits out backoff before reclaiming a failed item", async () => {
    const store = new InMemoryRunStateStore<string>();
    await store.initialize("round", entries(1), 0);
    const claim = await store.claimNext({
      workerId: "w1",
      leaseMs: 10_000,
      now: 0,
    });
    await store.fail(
      claim!.token,
      { name: "Error", message: "rate limited", at: 0 },
      0,
      { retryBackoffMs: 1_000 },
    );

    expect(
      await store.claimNext({ workerId: "w2", leaseMs: 10_000, now: 999 }),
    ).toBeNull();
    const retry = await store.claimNext({
      workerId: "w2",
      leaseMs: 10_000,
      now: 1_000,
    });
    expect(retry?.id).toBe(claim!.id);
  });

  it("skips all completed markers on a resumed worker without calling the task", async () => {
    const store = new InMemoryRunStateStore<string>();
    const firstTask = vi.fn(async ({ id }: { id: string }) => `result-${id}`);

    await runEvaluationWorker<{ id: string }, string>({
      store,
      runId: "resume-round",
      workerId: "first",
      items: entries(4),
      getItemId: (item) => item.id,
      task: firstTask as never,
      idlePollIntervalMs: 5,
    });
    expect(firstTask).toHaveBeenCalledTimes(4);

    const resumedTask = vi.fn(async () => "should-not-run");
    const resumed = await runEvaluationWorker<{ id: string }, string>({
      store,
      runId: "resume-round",
      workerId: "second",
      items: entries(4),
      getItemId: (item) => item.id,
      task: resumedTask as never,
      idlePollIntervalMs: 5,
    });

    expect(resumed.claims).toBe(0);
    expect(resumed.completed).toBe(0);
    expect(resumedTask).not.toHaveBeenCalled();
    const results = await store.completedResults();
    expect(results.map((entry) => entry.result)).toEqual([
      "result-item-0",
      "result-item-1",
      "result-item-2",
      "result-item-3",
    ]);
  });

  it("runs the configured number of concurrent claim slots", async () => {
    const store = new InMemoryRunStateStore<number>();
    const gate = deferred<void>();
    let active = 0;
    let maxActive = 0;

    const workerPromise = runEvaluationWorker<{ id: string }, number>({
      store,
      runId: "concurrency-round",
      workerId: "pool",
      items: entries(6),
      concurrency: 3,
      idlePollIntervalMs: 5,
      leaseMs: 5_000,
      task: async () => {
        active += 1;
        maxActive = Math.max(maxActive, active);
        await gate.promise;
        active -= 1;
        return 1;
      },
    });

    await vi.waitFor(() => expect(maxActive).toBe(3));
    gate.resolve();
    const summary = await workerPromise;
    expect(summary.completed).toBe(6);
    expect(maxActive).toBe(3);
  });

  it("stops claiming new items after the abort signal fires", async () => {
    const store = new InMemoryRunStateStore<string>();
    const gate = deferred<void>();
    const controller = new AbortController();

    const workerPromise = runEvaluationWorker<{ id: string }, string>({
      store,
      runId: "abort-round",
      workerId: "abort-worker",
      items: entries(3),
      concurrency: 1,
      idlePollIntervalMs: 5,
      leaseMs: 5_000,
      signal: controller.signal,
      task: async () => {
        await gate.promise;
        return "done";
      },
    });

    await vi.waitFor(async () => {
      const state = await store.snapshot();
      expect(
        state.order.some((id) => state.items[id].status === "claimed"),
      ).toBe(true);
    });
    controller.abort();
    gate.resolve();

    const summary = await workerPromise;
    expect(summary.stoppedBySignal).toBe(true);
    expect(summary.completed).toBe(1);
  });
});
