import {
  existsSync,
  mkdtempSync,
  mkdirSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";

import { afterEach, describe, expect, it } from "vitest";

import { FileRunStateStore } from "../../../scripts/eval-coordinator/file-run-state-store.js";

const tempDirs: string[] = [];

function createTempDir(prefix: string): string {
  const dir = mkdtempSync(path.join(tmpdir(), prefix));
  tempDirs.push(dir);
  return dir;
}

afterEach(() => {
  for (const dir of tempDirs.splice(0)) {
    rmSync(dir, { recursive: true, force: true });
  }
});

describe("FileRunStateStore", () => {
  it("persists state and result markers that a new store instance can reload", async () => {
    const stateDir = path.join(createTempDir("file-store-persist-"), "run");
    const entries = [
      { id: "a", index: 0 },
      { id: "b", index: 1 },
    ];

    const first = new FileRunStateStore<{ value: number }>({ stateDir });
    await first.initialize("round-1", entries, 1000);
    const claim = await first.claimNext({
      workerId: "w1",
      leaseMs: 60_000,
      now: 1000,
    });
    await first.complete(claim!.token, { value: 42 }, 1001);

    expect(existsSync(path.join(stateDir, "state.json"))).toBe(true);
    expect(existsSync(path.join(stateDir, "state.lock"))).toBe(false);

    // Simulate a fresh worker process opening the same directory.
    const second = new FileRunStateStore<{ value: number }>({ stateDir });
    const state = await second.snapshot();
    expect(state.runId).toBe("round-1");
    expect(state.items.a.status).toBe("completed");
    expect(state.items.a.result).toEqual({ value: 42 });

    const resultsDir = path.join(stateDir, "results");
    const markerFile = path.join(resultsDir, "000000-a.json");
    expect(existsSync(markerFile)).toBe(true);
    const marker = JSON.parse(readFileSync(markerFile, "utf8")) as {
      id: string;
      result: { value: number };
    };
    expect(marker.id).toBe("a");
    expect(marker.result).toEqual({ value: 42 });

    const completed = await second.completedResults();
    expect(completed).toHaveLength(1);
    expect(completed[0].result).toEqual({ value: 42 });
  });

  it("serializes concurrent claims so every item is claimed exactly once", async () => {
    const stateDir = path.join(createTempDir("file-store-concurrent-"), "run");
    const store = new FileRunStateStore<string>({ stateDir });
    const itemCount = 40;
    await store.initialize(
      "concurrent-round",
      Array.from({ length: itemCount }, (_, index) => ({
        id: `item-${index}`,
        index,
      })),
      Date.now(),
    );

    const allClaims: Array<{ id: string; token: string }> = [];
    const workers = Array.from({ length: 8 }, (_, workerIndex) =>
      (async () => {
        for (;;) {
          const claim = await store.claimNext({
            workerId: `worker-${workerIndex}`,
            leaseMs: 60_000,
            now: Date.now(),
          });
          if (!claim) {
            return;
          }
          allClaims.push({ id: claim.id, token: claim.token });
        }
      })(),
    );
    await Promise.all(workers);

    expect(allClaims).toHaveLength(itemCount);
    expect(new Set(allClaims.map((claim) => claim.id)).size).toBe(itemCount);
    expect(new Set(allClaims.map((claim) => claim.token)).size).toBe(itemCount);
    expect(existsSync(path.join(stateDir, "state.lock"))).toBe(false);

    await Promise.all(
      allClaims.map((claim) =>
        store.complete(claim.token, `result-${claim.id}`, Date.now()),
      ),
    );
    const state = await store.snapshot();
    expect(
      state.order.every((id) => state.items[id].status === "completed"),
    ).toBe(true);
  });

  it("reclaims a stale lock left by a killed worker", async () => {
    const stateDir = path.join(createTempDir("file-store-stale-lock-"), "run");
    mkdirSync(stateDir, { recursive: true });
    const lockDir = path.join(stateDir, "state.lock");
    mkdirSync(lockDir, { recursive: true });
    writeFileSync(
      path.join(lockDir, "owner.json"),
      JSON.stringify({
        token: "dead-owner",
        pid: 999999,
        createdAt: Date.now() - 60_000,
      }),
      "utf8",
    );

    const store = new FileRunStateStore<string>({
      stateDir,
      lockStaleMs: 1_000,
      lockRetryIntervalMs: 5,
    });
    const state = await store.initialize(
      "round",
      [{ id: "a", index: 0 }],
      Date.now(),
    );
    expect(state.order).toEqual(["a"]);
    expect(existsSync(lockDir)).toBe(false);
  });

  it("times out when a fresh lock is held by another live worker", async () => {
    const stateDir = path.join(createTempDir("file-store-fresh-lock-"), "run");
    mkdirSync(stateDir, { recursive: true });
    const lockDir = path.join(stateDir, "state.lock");
    mkdirSync(lockDir, { recursive: true });
    writeFileSync(
      path.join(lockDir, "owner.json"),
      JSON.stringify({ token: "live-owner", pid: 1, createdAt: Date.now() }),
      "utf8",
    );

    const store = new FileRunStateStore<string>({
      stateDir,
      lockStaleMs: 60_000,
      lockRetryIntervalMs: 10,
      lockAcquireTimeoutMs: 300,
    });

    await expect(
      store.initialize("round", [{ id: "a", index: 0 }], Date.now()),
    ).rejects.toThrow(/Timed out after \d+ms waiting for coordination lock/);
  });

  it("sanitizes unsafe item ids in result file names", async () => {
    const stateDir = path.join(createTempDir("file-store-slug-"), "run");
    const store = new FileRunStateStore<string>({ stateDir });
    await store.initialize(
      "round",
      [{ id: "row/2026-12-06:评测#1", index: 7 }],
      0,
    );
    const claim = await store.claimNext({
      workerId: "w",
      leaseMs: 60_000,
      now: 0,
    });
    const item = await store.complete(claim!.token, "ok", 1);

    expect(item.resultRef).toMatch(/^results[\\/]\d{6}-.+\.json$/);
    const markerPath = path.join(stateDir, item.resultRef!);
    expect(existsSync(markerPath)).toBe(true);
  });
});
