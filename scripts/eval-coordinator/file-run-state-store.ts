/**
 * Durable file-backed {@link RunStateStore} for coordinating several worker
 * *processes* on one machine (or a shared filesystem).
 *
 * Layout under `stateDir`:
 *
 * ```text
 * state.json                 # full run state (atomic temp + rename)
 * state.lock/                # exclusive lock directory (mkdir = O_EXCL)
 *   owner.json               # lock owner token / pid / acquired-at
 * results/
 *   000000-data-001.json    # per-item result marker (atomic write)
 * ```
 *
 * Mutual exclusion: every store operation runs inside {@link withLock}, which
 * acquires `state.lock` with `mkdir`. The state document is written to a temp
 * file and renamed into place, so readers never see a half-written document.
 * Stale locks from killed workers are reclaimed after `lockStaleMs`.
 *
 * This file is Node-specific (uses `node:` built-ins) and therefore lives in
 * `scripts/`, outside the universal `@langfuse/client` package source.
 */

import { randomUUID } from "node:crypto";
import { mkdir, readFile, rm, rename, writeFile } from "node:fs/promises";
import path from "node:path";

import { RunStateStore } from "../../packages/client/src/experiment/coordination/store.js";
import { CoordinationError } from "../../packages/client/src/experiment/coordination/types.js";
import type {
  EvaluationItemState,
  EvaluationRunState,
} from "../../packages/client/src/experiment/coordination/types.js";

export interface FileRunStateStoreOptions {
  /** Directory holding `state.json`, the lock and `results/`. */
  stateDir: string;
  /**
   * A lock held longer than this is considered stale (worker killed / network
   * drop) and reclaimed. Default 30000ms.
   */
  lockStaleMs?: number;
  /** Delay between lock acquisition attempts. Default 25ms. */
  lockRetryIntervalMs?: number;
  /** Give up waiting for the lock after this long. Default 60000ms. */
  lockAcquireTimeoutMs?: number;
  /** Write per-item result marker files under `results/`. Default true. */
  resultFiles?: boolean;
}

interface LockOwner {
  token: string;
  pid: number;
  createdAt: number;
}

const DEFAULT_LOCK_STALE_MS = 30_000;
const DEFAULT_LOCK_RETRY_MS = 25;
const DEFAULT_LOCK_ACQUIRE_TIMEOUT_MS = 60_000;

function isNodeError(error: unknown, code: string): boolean {
  return (
    typeof error === "object" &&
    error !== null &&
    "code" in error &&
    (error as { code?: unknown }).code === code
  );
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function safeFileSlug(value: string): string {
  const slug = value
    .replace(/[^a-zA-Z0-9._-]+/g, "_")
    .replace(/^_+|_+$/g, "")
    .slice(0, 80);
  return slug || "item";
}

/**
 * File-backed coordination store shared by multiple worker processes.
 *
 * @typeParam TResult - Result type produced by evaluation tasks.
 */
export class FileRunStateStore<
  TResult = unknown,
> extends RunStateStore<TResult> {
  readonly kind = "file" as const;

  private readonly stateDir: string;
  private readonly stateFile: string;
  private readonly lockDir: string;
  private readonly lockOwnerFile: string;
  private readonly resultsDir: string;
  private readonly lockStaleMs: number;
  private readonly lockRetryIntervalMs: number;
  private readonly lockAcquireTimeoutMs: number;
  private readonly writeResultFiles: boolean;
  private readonly ownerToken = randomUUID();

  constructor(options: FileRunStateStoreOptions) {
    super();
    this.stateDir = options.stateDir;
    this.stateFile = path.join(this.stateDir, "state.json");
    this.lockDir = path.join(this.stateDir, "state.lock");
    this.lockOwnerFile = path.join(this.lockDir, "owner.json");
    this.resultsDir = path.join(this.stateDir, "results");
    this.lockStaleMs = options.lockStaleMs ?? DEFAULT_LOCK_STALE_MS;
    this.lockRetryIntervalMs =
      options.lockRetryIntervalMs ?? DEFAULT_LOCK_RETRY_MS;
    this.lockAcquireTimeoutMs =
      options.lockAcquireTimeoutMs ?? DEFAULT_LOCK_ACQUIRE_TIMEOUT_MS;
    this.writeResultFiles = options.resultFiles ?? true;
  }

  protected async readState(): Promise<EvaluationRunState<TResult> | null> {
    let raw: string;
    try {
      raw = await readFile(this.stateFile, "utf8");
    } catch (error) {
      if (isNodeError(error, "ENOENT")) {
        return null;
      }
      throw new CoordinationError(
        `Failed to read coordination state at ${this.stateFile}`,
        { cause: error },
      );
    }
    try {
      return JSON.parse(raw) as EvaluationRunState<TResult>;
    } catch (error) {
      throw new CoordinationError(
        `Coordination state at ${this.stateFile} is not valid JSON`,
        { cause: error },
      );
    }
  }

  protected async writeState(
    state: EvaluationRunState<TResult>,
  ): Promise<void> {
    await mkdir(this.stateDir, { recursive: true });
    const tempFile = path.join(
      this.stateDir,
      `.state.json.${process.pid}.${this.ownerToken.slice(0, 8)}.${randomUUID()}.tmp`,
    );
    try {
      await writeFile(tempFile, `${JSON.stringify(state, null, 2)}\n`, "utf8");
      await rename(tempFile, this.stateFile);
    } catch (error) {
      await rm(tempFile, { force: true }).catch(() => undefined);
      throw new CoordinationError(
        `Failed to persist coordination state at ${this.stateFile}`,
        { cause: error },
      );
    }
  }

  protected async writeItemResult(
    item: EvaluationItemState<TResult>,
    result: TResult,
  ): Promise<string | undefined> {
    if (!this.writeResultFiles) {
      return undefined;
    }
    await mkdir(this.resultsDir, { recursive: true });
    const fileName = `${String(item.index).padStart(6, "0")}-${safeFileSlug(item.id)}.json`;
    const targetFile = path.join(this.resultsDir, fileName);
    const tempFile = `${targetFile}.tmp-${process.pid}-${randomUUID()}`;
    const marker = {
      id: item.id,
      index: item.index,
      completedAt: item.completedAt ?? Date.now(),
      result,
    };
    try {
      await writeFile(tempFile, `${JSON.stringify(marker, null, 2)}\n`, "utf8");
      await rename(tempFile, targetFile);
    } catch (error) {
      await rm(tempFile, { force: true }).catch(() => undefined);
      throw new CoordinationError(
        `Failed to write result marker for item "${item.id}"`,
        { cause: error },
      );
    }
    return path.relative(this.stateDir, targetFile);
  }

  protected async withLock<T>(task: () => Promise<T>): Promise<T> {
    await this.acquireLock();
    try {
      return await task();
    } finally {
      await this.releaseLock();
    }
  }

  private async readLockOwner(): Promise<LockOwner | null> {
    try {
      const raw = await readFile(this.lockOwnerFile, "utf8");
      return JSON.parse(raw) as LockOwner;
    } catch {
      return null;
    }
  }

  private async acquireLock(): Promise<void> {
    await mkdir(this.stateDir, { recursive: true });
    const deadline = Date.now() + this.lockAcquireTimeoutMs;
    for (;;) {
      try {
        await mkdir(this.lockDir);
        const owner: LockOwner = {
          token: this.ownerToken,
          pid: process.pid,
          createdAt: Date.now(),
        };
        await writeFile(
          this.lockOwnerFile,
          `${JSON.stringify(owner)}\n`,
          "utf8",
        );
        return;
      } catch (error) {
        if (!isNodeError(error, "EEXIST")) {
          throw new CoordinationError(
            `Failed to acquire coordination lock at ${this.lockDir}`,
            { cause: error },
          );
        }

        const owner = await this.readLockOwner();
        if (owner && Date.now() - owner.createdAt > this.lockStaleMs) {
          // Previous holder died (or stalled past the stale threshold). Reclaim.
          await rm(this.lockDir, { recursive: true, force: true });
          continue;
        }

        if (Date.now() >= deadline) {
          throw new CoordinationError(
            `Timed out after ${this.lockAcquireTimeoutMs}ms waiting for coordination lock at ${this.lockDir}`,
          );
        }
        await sleep(this.lockRetryIntervalMs);
      }
    }
  }

  private async releaseLock(): Promise<void> {
    try {
      const owner = await this.readLockOwner();
      // Only release a lock we still own. If it was reclaimed as stale and
      // taken by another worker, removing it here would break their exclusivity.
      if (owner && owner.token !== this.ownerToken) {
        return;
      }
      await rm(this.lockOwnerFile, { force: true });
      await rm(this.lockDir, { recursive: true, force: true });
    } catch {
      // Lock release is best-effort; the stale-lock reaper handles leftovers.
    }
  }
}
