import {
  generateUUID,
  getGlobalLogger,
  type CreateScoreRequest,
} from "@langfuse/core";

/**
 * Configuration for the optional local score buffer.
 *
 * The buffer is only needed for Node.js applications. When enabled, accepted
 * scores are written to disk before they are sent, so a rejected request,
 * process restart, or another worker can resume delivery.
 *
 * @public
 */
export interface ScoreBufferOptions {
  /**
   * Directory used to store pending scores and the writer lock. All processes
   * that should share the same buffer must use the same directory.
   */
  directory?: string;

  /**
   * Alias for `directory`.
   */
  path?: string;

  /**
   * Alias for `directory`.
   */
  dir?: string;

  /**
   * Time in milliseconds after which a lock owned by another host is
   * considered stale. Locks owned by a process on the same host are also
   * released immediately once that process is no longer running.
   *
   * @defaultValue 30000
   */
  lockTimeoutMs?: number;

  /**
   * Frequency in milliseconds at which an idle process checks the shared
   * buffer for work left behind by another worker.
   *
   * @defaultValue 1000
   */
  retryIntervalMs?: number;
}

export type ScoreBufferConfig = boolean | string | ScoreBufferOptions;

interface FileSystem {
  closeSync(fd: number): void;
  existsSync(path: string): boolean;
  fsyncSync(fd: number): void;
  linkSync(oldPath: string, newPath: string): void;
  mkdirSync(
    path: string,
    options?: { recursive?: boolean; mode?: number },
  ): void;
  openSync(path: string, flags: string, mode?: number): number;
  readFileSync(path: string, encoding: "utf8"): string;
  readdirSync(path: string, options?: { withFileTypes?: false }): string[];
  renameSync(oldPath: string, newPath: string): void;
  rmSync(
    path: string,
    options?: { recursive?: boolean; force?: boolean },
  ): void;
  statSync(path: string): { mtimeMs: number };
  unlinkSync(path: string): void;
  utimesSync(path: string, atime: number, mtime: number): void;
  writeFileSync(fd: number, data: string, encoding: "utf8"): void;
}

interface Path {
  dirname(path: string): string;
  join(...paths: string[]): string;
  resolve(path: string): string;
}

interface Os {
  hostname(): string;
}

interface LockMetadata {
  version: 1;
  token: string;
  pid: number;
  hostname: string;
  createdAt: string;
}

interface PersistedScoreRecord {
  version: 1;
  recordId: string;
  queuedAt: string;
  score: CreateScoreRequest;
}

export interface BufferedScore {
  fileName: string;
  path: string;
  score: CreateScoreRequest;
}

export interface ScoreBufferLock {
  release(): void;
}

interface NodeBuiltins {
  fs: FileSystem;
  os: Os;
  path: Path;
  process: {
    pid: number;
    kill(pid: number, signal: 0): boolean;
  };
}

function getNodeBuiltins(): NodeBuiltins | undefined {
  const processObject = (globalThis as any).process;
  const getBuiltinModule = processObject?.getBuiltinModule;
  if (typeof getBuiltinModule !== "function") {
    return undefined;
  }

  return {
    fs: getBuiltinModule("node:fs"),
    os: getBuiltinModule("node:os"),
    path: getBuiltinModule("node:path"),
    process: processObject,
  };
}

function getErrorCode(err: unknown): string | undefined {
  return typeof err === "object" && err !== null
    ? (err as { code?: string }).code
    : undefined;
}

function isValidScoreRecord(value: unknown): value is PersistedScoreRecord {
  if (typeof value !== "object" || value === null) {
    return false;
  }

  const record = value as Partial<PersistedScoreRecord>;
  const score = record.score as Partial<CreateScoreRequest> | undefined;

  return (
    record.version === 1 &&
    typeof record.recordId === "string" &&
    typeof record.queuedAt === "string" &&
    typeof score === "object" &&
    score !== null &&
    typeof score.name === "string" &&
    (typeof score.value === "string" ||
      (typeof score.value === "number" && Number.isFinite(score.value)))
  );
}

function positiveNumber(value: number | undefined, fallback: number): number {
  return typeof value === "number" && Number.isFinite(value) && value > 0
    ? value
    : fallback;
}

/**
 * Durable score buffer backed by a shared directory.
 *
 * Every score is stored as its own complete JSON file using an atomic
 * temporary-file + rename write. A lock file ensures only one process drains
 * the shared directory at a time. Successfully delivered files are moved into
 * a committed directory as one batch and then removed.
 *
 * @public
 */
export class ScoreBuffer {
  private readonly fs: FileSystem;
  private readonly os: Os;
  private readonly path: Path;
  private readonly process: NodeBuiltins["process"];
  private readonly rootDirectory: string;
  private readonly pendingDirectory: string;
  private readonly committedDirectory: string;
  private readonly corruptDirectory: string;
  private readonly lockPath: string;
  private readonly lockTimeoutMs: number;
  private readonly heartbeatIntervalMs: number;

  /**
   * Frequency in milliseconds at which idle workers check for pending work.
   */
  public readonly retryIntervalMs: number;

  constructor(options: ScoreBufferOptions) {
    const builtins = getNodeBuiltins();
    if (!builtins) {
      throw new Error(
        "Local score buffering requires a Node.js runtime with process.getBuiltinModule support.",
      );
    }

    const directory = options.directory ?? options.path ?? options.dir;
    if (!directory) {
      throw new Error(
        "A score buffer directory is required. Set scoreBuffer.directory or LANGFUSE_SCORE_BUFFER_PATH.",
      );
    }

    this.fs = builtins.fs;
    this.os = builtins.os;
    this.path = builtins.path;
    this.process = builtins.process;
    this.rootDirectory = this.path.resolve(directory);
    this.pendingDirectory = this.path.join(this.rootDirectory, "pending");
    this.committedDirectory = this.path.join(this.rootDirectory, "committed");
    this.corruptDirectory = this.path.join(this.rootDirectory, "corrupt");
    this.lockPath = this.path.join(this.rootDirectory, "score-buffer.lock");
    this.lockTimeoutMs = positiveNumber(options.lockTimeoutMs, 30_000);
    this.heartbeatIntervalMs = Math.max(
      100,
      Math.min(10_000, Math.floor(this.lockTimeoutMs / 3)),
    );
    this.retryIntervalMs = positiveNumber(options.retryIntervalMs, 1_000);

    this.fs.mkdirSync(this.rootDirectory, { recursive: true });
    this.fs.mkdirSync(this.pendingDirectory, { recursive: true });
  }

  /**
   * Durably stores a score before its API request is attempted.
   */
  public enqueue(score: CreateScoreRequest): void {
    const queuedAt = new Date().toISOString();
    const recordId = generateUUID();
    const fileName = `${String(Date.now()).padStart(13, "0")}-${recordId}.json`;
    const record: PersistedScoreRecord = {
      version: 1,
      recordId,
      queuedAt,
      score,
    };

    this.atomicWrite(
      this.path.join(this.pendingDirectory, fileName),
      JSON.stringify(record),
    );
  }

  /**
   * Returns every complete, readable score in queue order. Partially written
   * temporary files are ignored, and corrupt records are quarantined without
   * preventing other records from being delivered.
   */
  public readPending(): BufferedScore[] {
    let entries: string[];
    try {
      entries = this.fs.readdirSync(this.pendingDirectory);
    } catch (err) {
      getGlobalLogger().error("Failed to read score buffer directory:", err);
      return [];
    }

    return entries
      .filter((entry) => entry.endsWith(".json"))
      .sort()
      .flatMap((entry) => {
        const filePath = this.path.join(this.pendingDirectory, entry);

        try {
          const parsed = JSON.parse(this.fs.readFileSync(filePath, "utf8"));
          if (!isValidScoreRecord(parsed)) {
            this.quarantineCorruptFile(entry, filePath);
            return [];
          }

          return [
            {
              fileName: entry,
              path: filePath,
              score: parsed.score,
            },
          ];
        } catch (err) {
          this.quarantineCorruptFile(entry, filePath);
          getGlobalLogger().warn(
            `Ignoring unreadable buffered score ${entry}.`,
            err,
          );
          return [];
        }
      });
  }

  /**
   * Returns true when at least one complete pending score file exists.
   */
  public hasPending(): boolean {
    try {
      return this.fs
        .readdirSync(this.pendingDirectory)
        .some((entry) => entry.endsWith(".json"));
    } catch {
      return false;
    }
  }

  /**
   * Acquires the single-writer lock for this buffer directory.
   */
  public acquireLock(): ScoreBufferLock | null {
    for (let attempt = 0; attempt < 3; attempt++) {
      const token = generateUUID();
      const tempLockPath = `${this.lockPath}.${token}.tmp`;

      try {
        const fd = this.fs.openSync(tempLockPath, "wx", 0o600);
        try {
          const metadata: LockMetadata = {
            version: 1,
            token,
            pid: this.process.pid,
            hostname: this.os.hostname(),
            createdAt: new Date().toISOString(),
          };
          this.fs.writeFileSync(fd, JSON.stringify(metadata), "utf8");
          try {
            this.fs.fsyncSync(fd);
          } catch {
            // Some platforms/filesystems do not support fsync on lock files.
          }
        } finally {
          this.fs.closeSync(fd);
        }

        // Linking a complete metadata file makes acquisition atomic: another
        // process can never observe a half-written owner record.
        this.fs.linkSync(tempLockPath, this.lockPath);
        return this.createLockHandle(token);
      } catch (err) {
        if (getErrorCode(err) !== "EEXIST") {
          getGlobalLogger().error("Failed to acquire score buffer lock:", err);
          return null;
        }

        if (!this.isLockStale()) {
          return null;
        }

        try {
          this.fs.unlinkSync(this.lockPath);
        } catch (unlinkErr) {
          if (getErrorCode(unlinkErr) !== "ENOENT") {
            getGlobalLogger().warn(
              "Failed to remove stale score buffer lock:",
              unlinkErr,
            );
            return null;
          }
        }
      } finally {
        try {
          this.fs.unlinkSync(tempLockPath);
        } catch {
          // Best effort cleanup.
        }
      }
    }

    return null;
  }

  /**
   * Removes committed directories left behind by a killed process. This must
   * only be called while holding the writer lock.
   */
  public cleanupCommitted(): void {
    if (!this.fs.existsSync(this.committedDirectory)) {
      return;
    }

    let entries: string[];
    try {
      entries = this.fs.readdirSync(this.committedDirectory);
    } catch (err) {
      getGlobalLogger().warn("Failed to inspect committed score batches:", err);
      return;
    }

    for (const entry of entries) {
      try {
        this.fs.rmSync(this.path.join(this.committedDirectory, entry), {
          recursive: true,
          force: true,
        });
      } catch (err) {
        getGlobalLogger().warn(
          "Failed to clean up committed score batch:",
          err,
        );
      }
    }
  }

  /**
   * Atomically marks a successfully delivered batch as committed and removes
   * its files. The caller must hold the writer lock.
   */
  public commitBatch(batch: BufferedScore[]): void {
    if (batch.length === 0) {
      return;
    }

    const committedBatchDirectory = this.path.join(
      this.committedDirectory,
      generateUUID(),
    );
    this.fs.mkdirSync(committedBatchDirectory, { recursive: true });

    for (const record of batch) {
      try {
        this.fs.renameSync(
          record.path,
          this.path.join(committedBatchDirectory, record.fileName),
        );
      } catch (err) {
        // The API accepted the whole batch. Any file we could not move remains
        // pending and may be retried with its stable score ID.
        getGlobalLogger().warn(
          "Failed to commit buffered score after delivery:",
          err,
        );
      }
    }

    try {
      this.fs.rmSync(committedBatchDirectory, {
        recursive: true,
        force: true,
      });
    } catch (err) {
      // A future lock owner removes committed batches during recovery.
      getGlobalLogger().debug("Deferred committed score cleanup:", err);
    }
  }

  private atomicWrite(filePath: string, contents: string): void {
    const tempPath = `${filePath}.${generateUUID()}.tmp`;
    let fd: number | undefined;

    try {
      fd = this.fs.openSync(tempPath, "wx", 0o600);
      this.fs.writeFileSync(fd, contents, "utf8");
      this.fs.fsyncSync(fd);
      this.fs.closeSync(fd);
      fd = undefined;
      this.fs.renameSync(tempPath, filePath);
      this.syncDirectory(this.path.dirname(filePath));
    } finally {
      if (fd !== undefined) {
        try {
          this.fs.closeSync(fd);
        } catch {
          // Best effort cleanup.
        }
      }

      try {
        if (this.fs.existsSync(tempPath)) {
          this.fs.unlinkSync(tempPath);
        }
      } catch {
        // Best effort cleanup.
      }
    }
  }

  private syncDirectory(directory: string): void {
    try {
      const fd = this.fs.openSync(directory, "r");
      try {
        this.fs.fsyncSync(fd);
      } finally {
        this.fs.closeSync(fd);
      }
    } catch {
      // Directory fsync is not available on every platform.
    }
  }

  private quarantineCorruptFile(fileName: string, filePath: string): void {
    try {
      this.fs.mkdirSync(this.corruptDirectory, { recursive: true });
      this.fs.renameSync(
        filePath,
        this.path.join(
          this.corruptDirectory,
          `${fileName}.${generateUUID()}.corrupt`,
        ),
      );
    } catch (err) {
      getGlobalLogger().debug(
        `Failed to quarantine corrupt buffered score ${fileName}.`,
        err,
      );
    }
  }

  private createLockHandle(token: string): ScoreBufferLock {
    let heartbeatTimer: any = null;
    let released = false;

    const scheduleHeartbeat = () => {
      if (released) {
        return;
      }

      heartbeatTimer = setTimeout(() => {
        heartbeatTimer = null;
        if (released) {
          return;
        }

        try {
          const now = Date.now() / 1_000;
          this.fs.utimesSync(this.lockPath, now, now);
        } catch {
          // The lock may have been reclaimed. The token check on release below
          // prevents us from deleting another worker's lock.
        }
        scheduleHeartbeat();
      }, this.heartbeatIntervalMs);
      heartbeatTimer?.unref?.();
    };

    scheduleHeartbeat();

    return {
      release: () => {
        if (released) {
          return;
        }
        released = true;

        if (heartbeatTimer) {
          clearTimeout(heartbeatTimer);
          heartbeatTimer = null;
        }

        try {
          const parsed = JSON.parse(
            this.fs.readFileSync(this.lockPath, "utf8"),
          ) as Partial<LockMetadata>;
          if (parsed.token !== token) {
            return;
          }
        } catch {
          return;
        }

        try {
          this.fs.unlinkSync(this.lockPath);
        } catch (err) {
          if (getErrorCode(err) !== "ENOENT") {
            getGlobalLogger().warn("Failed to release score buffer lock:", err);
          }
        }
      },
    };
  }

  private isLockStale(): boolean {
    let mtimeMs: number;
    try {
      mtimeMs = this.fs.statSync(this.lockPath).mtimeMs;
    } catch (err) {
      return getErrorCode(err) === "ENOENT";
    }

    let metadata: Partial<LockMetadata> | undefined;
    try {
      metadata = JSON.parse(this.fs.readFileSync(this.lockPath, "utf8"));
    } catch {
      metadata = undefined;
    }

    if (
      metadata?.hostname === this.os.hostname() &&
      typeof metadata.pid === "number"
    ) {
      return !this.isProcessAlive(metadata.pid);
    }

    return Date.now() - mtimeMs > this.lockTimeoutMs;
  }

  private isProcessAlive(pid: number): boolean {
    try {
      this.process.kill(pid, 0);
      return true;
    } catch (err) {
      return getErrorCode(err) !== "ESRCH";
    }
  }
}
