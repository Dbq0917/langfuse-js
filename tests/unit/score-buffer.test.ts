import {
  mkdtempSync,
  readdirSync,
  readFileSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { hostname, tmpdir } from "node:os";
import { join } from "node:path";

import { ScoreBuffer, ScoreManager } from "@langfuse/client";
import { LangfuseAPIClient } from "@langfuse/core";
import { afterEach, describe, expect, it, vi } from "vitest";

function makeApiClient(create: ReturnType<typeof vi.fn>) {
  return {
    scores: { create },
  } as unknown as LangfuseAPIClient;
}

function makeManager(
  directory: string,
  create: ReturnType<typeof vi.fn>,
  options: { retryIntervalMs?: number; lockTimeoutMs?: number } = {},
) {
  return new ScoreManager({
    apiClient: makeApiClient(create),
    scoreBuffer: {
      directory,
      retryIntervalMs: options.retryIntervalMs ?? 5_000,
      lockTimeoutMs: options.lockTimeoutMs,
    },
  });
}

function pendingFiles(directory: string): string[] {
  return readdirSync(join(directory, "pending")).filter((file) =>
    file.endsWith(".json"),
  );
}

describe("optional local score buffer", () => {
  const directories: string[] = [];

  function tempDirectory() {
    const directory = mkdtempSync(join(tmpdir(), "langfuse-score-buffer-"));
    directories.push(directory);
    return directory;
  }

  afterEach(() => {
    for (const directory of directories.splice(0)) {
      rmSync(directory, { recursive: true, force: true });
    }
    vi.restoreAllMocks();
  });

  it("keeps a rejected batch and sends the same score IDs after restart", async () => {
    const directory = tempDirectory();
    const firstCreate = vi.fn().mockRejectedValue(new Error("API unavailable"));
    const first = makeManager(directory, firstCreate);

    first.create({ name: "quality", value: 1 });
    first.create({ name: "quality", value: 2 });
    await first.shutdown();

    expect(firstCreate).toHaveBeenCalledOnce();
    expect(pendingFiles(directory)).toHaveLength(2);

    const queuedIds = pendingFiles(directory).map((file) => {
      const record = JSON.parse(
        readFileSync(join(directory, "pending", file), "utf8"),
      );
      return record.score.id;
    });
    const secondCreate = vi.fn().mockResolvedValue({ message: "Accepted" });
    const second = makeManager(directory, secondCreate);

    await second.flush();

    expect(secondCreate).toHaveBeenCalledOnce();
    expect(secondCreate.mock.calls[0][0].map((score: any) => score.id)).toEqual(
      queuedIds,
    );
    expect(pendingFiles(directory)).toHaveLength(0);
    await second.shutdown();
  });

  it("automatically drains backlog left by a stopped worker", async () => {
    const directory = tempDirectory();
    const failingCreate = vi.fn().mockRejectedValue(new Error("offline"));
    const stopped = makeManager(directory, failingCreate);
    stopped.create({ name: "quality", value: 1 });
    await stopped.shutdown();

    const recoveringCreate = vi.fn().mockResolvedValue({ message: "Accepted" });
    const recovering = makeManager(directory, recoveringCreate, {
      retryIntervalMs: 20,
    });

    await vi.waitFor(() => expect(recoveringCreate).toHaveBeenCalledOnce());
    await recovering.shutdown();
  });

  it("lets only one worker drain the shared directory", async () => {
    const directory = tempDirectory();
    const creates = [vi.fn(), vi.fn()];
    creates[0].mockImplementation(
      () =>
        new Promise((resolve) =>
          setTimeout(() => resolve({ message: "Accepted" }), 50),
        ),
    );
    creates[1].mockResolvedValue({ message: "Accepted" });

    const first = makeManager(directory, creates[0]);
    const second = makeManager(directory, creates[1]);
    first.create({ name: "first", value: 1 });
    second.create({ name: "second", value: 2 });

    await Promise.all([first.flush(), second.flush()]);

    expect(creates[0]).toHaveBeenCalledOnce();
    expect(creates[0].mock.calls[0][0]).toHaveLength(2);
    expect(creates[1]).not.toHaveBeenCalled();
    expect(pendingFiles(directory)).toHaveLength(0);

    await first.shutdown();
    await second.shutdown();
  });

  it("does not deliver twice after a successful flush", async () => {
    const directory = tempDirectory();
    const create = vi.fn().mockResolvedValue({ message: "Accepted" });
    const manager = makeManager(directory, create);

    manager.create({ name: "quality", value: 1 });
    await manager.flush();
    await manager.flush();

    expect(create).toHaveBeenCalledOnce();
    await manager.shutdown();
  });

  it("drains scores created while an earlier flush is in flight", async () => {
    const directory = tempDirectory();
    let finishFirstRequest: ((value: unknown) => void) | undefined;
    const create = vi
      .fn()
      .mockImplementationOnce(
        () =>
          new Promise((resolve) => {
            finishFirstRequest = resolve;
          }),
      )
      .mockResolvedValue({ message: "Accepted" });
    const manager = makeManager(directory, create);

    manager.create({ name: "first", value: 1 });
    const flush = manager.flush();
    await vi.waitFor(() => expect(create).toHaveBeenCalledOnce());

    manager.create({ name: "second", value: 2 });
    finishFirstRequest?.({ message: "Accepted" });
    await flush;

    expect(create).toHaveBeenCalledTimes(2);
    expect(pendingFiles(directory)).toHaveLength(0);
    await manager.shutdown();
  });

  it("retains the whole batch on a partial 207 response", async () => {
    const directory = tempDirectory();
    const create = vi.fn().mockResolvedValue({
      accepted: 1,
      rejected: 1,
      errors: [{ message: "Invalid score value" }],
    });
    const manager = makeManager(directory, create);

    manager.create({ name: "quality", value: 1 });
    manager.create({ name: "quality", value: 2 });
    await manager.shutdown();

    expect(create).toHaveBeenCalledOnce();
    expect(pendingFiles(directory)).toHaveLength(2);
  });

  it("ignores partial temp files and quarantines corrupt records", async () => {
    const directory = tempDirectory();
    const create = vi.fn().mockResolvedValue({ message: "Accepted" });
    const manager = makeManager(directory, create);

    manager.create({ name: "valid", value: 1 });
    writeFileSync(
      join(directory, "pending", "partial-score.json.tmp"),
      '{"version":1,"score":',
    );
    writeFileSync(
      join(directory, "pending", "0000000000000-corrupt.json"),
      '{"broken":',
    );

    await manager.flush();

    expect(create).toHaveBeenCalledOnce();
    expect(create.mock.calls[0][0]).toHaveLength(1);
    expect(pendingFiles(directory)).toHaveLength(0);
    expect(readdirSync(join(directory, "corrupt"))).toHaveLength(1);
    await manager.shutdown();
  });

  it("reclaims a lock whose owning process is gone", async () => {
    const directory = tempDirectory();
    const scoreBuffer = new ScoreBuffer({ directory });
    scoreBuffer.enqueue({
      id: "score-id",
      name: "quality",
      value: 1,
    });
    writeFileSync(
      join(directory, "score-buffer.lock"),
      JSON.stringify({
        version: 1,
        token: "dead-worker",
        pid: 999_999,
        hostname: hostname(),
        createdAt: new Date().toISOString(),
      }),
    );

    const create = vi.fn().mockResolvedValue({ message: "Accepted" });
    const manager = makeManager(directory, create);
    await manager.flush();

    expect(create).toHaveBeenCalledOnce();
    expect(create.mock.calls[0][0][0].id).toBe("score-id");
    await manager.shutdown();
  });

  it("can be enabled through the environment", async () => {
    const directory = tempDirectory();
    vi.stubEnv("LANGFUSE_SCORE_BUFFER_PATH", directory);
    const create = vi.fn().mockResolvedValue({ message: "Accepted" });
    const manager = new ScoreManager({ apiClient: makeApiClient(create) });

    manager.create({ name: "quality", value: 1 });
    await manager.flush();

    expect(create).toHaveBeenCalledOnce();
    expect(pendingFiles(directory)).toHaveLength(0);
    await manager.shutdown();
    vi.unstubAllEnvs();
  });
});
