#!/usr/bin/env node
/**
 * Worker process entry for coordinated evaluation runs.
 *
 * Runs one worker against a {@link FileRunStateStore}. Launch two (or more)
 * processes with the same `--state-dir` and `--run-id` to share one round:
 *
 * ```bash
 * pnpm exec tsx scripts/eval-coordinator/worker-cli.ts \
 *   --state-dir ./eval-run --run-id nightly-2026-12-06 \
 *   --worker-id worker-1 --items ./items.json \
 *   --task-module ./my-eval-task.ts
 *
 * pnpm exec tsx scripts/eval-coordinator/worker-cli.ts \
 *   --state-dir ./eval-run --run-id nightly-2026-12-06 \
 *   --worker-id worker-2 --items ./items.json \
 *   --task-module ./my-eval-task.ts
 * ```
 *
 * Without `--task-module` a built-in simulated task is used (driven by item
 * fields `delayMs`, `failFirst`, `failOnAttempt`, `crash`) so the scheduling
 * semantics can be exercised without any model credentials.
 *
 * The final JSON summary is printed to stdout; human progress goes to stderr.
 */

import { appendFile, readFile } from "node:fs/promises";
import { resolve } from "node:path";
import { pathToFileURL } from "node:url";

import { FileRunStateStore } from "./file-run-state-store.js";
import { runEvaluationWorker } from "../../packages/client/src/experiment/coordination/worker.js";
import type {
  EvaluationTask,
  EvaluationWorkerEvent,
} from "../../packages/client/src/experiment/coordination/worker.js";

interface CliOptions {
  stateDir: string;
  runId: string;
  workerId: string;
  itemsPath: string;
  taskModule?: string;
  executionLog?: string;
  concurrency: number;
  leaseMs: number;
  heartbeatIntervalMs?: number;
  pollMs: number;
  maxAttempts?: number;
  retryBackoffMs: number;
  lockStaleMs?: number;
  crashOnItem?: string;
  taskDelayMs: number;
}

function parseArgs(argv: string[]): CliOptions {
  const values = new Map<string, string>();
  const flags = new Set<string>();
  for (let i = 0; i < argv.length; i += 1) {
    const arg = argv[i];
    if (arg.startsWith("--")) {
      const key = arg.slice(2);
      const next = argv[i + 1];
      if (next === undefined || next.startsWith("--")) {
        flags.add(key);
      } else {
        values.set(key, next);
        i += 1;
      }
    }
  }

  const required = ["state-dir", "items"];
  for (const key of required) {
    if (!values.has(key)) {
      throw new Error(`Missing required argument --${key}`);
    }
  }

  const numberOption = (key: string, fallback: number): number => {
    const raw = values.get(key);
    if (raw === undefined) {
      return fallback;
    }
    const parsed = Number(raw);
    if (!Number.isFinite(parsed) || parsed < 0) {
      throw new Error(`Invalid numeric value for --${key}: ${raw}`);
    }
    return parsed;
  };

  return {
    stateDir: resolve(values.get("state-dir")!),
    runId: values.get("run-id") ?? `run-${Date.now()}`,
    workerId: values.get("worker-id") ?? `cli-${process.pid}`,
    itemsPath: resolve(values.get("items")!),
    taskModule: values.get("task-module")
      ? resolve(values.get("task-module")!)
      : undefined,
    executionLog: values.get("execution-log")
      ? resolve(values.get("execution-log")!)
      : undefined,
    concurrency: numberOption("concurrency", 1),
    leaseMs: numberOption("lease-ms", 30_000),
    heartbeatIntervalMs: values.has("heartbeat-ms")
      ? numberOption("heartbeat-ms", 0) || undefined
      : undefined,
    pollMs: numberOption("poll-ms", 50),
    maxAttempts: values.has("max-attempts")
      ? numberOption("max-attempts", 0) || undefined
      : undefined,
    retryBackoffMs: numberOption("retry-backoff-ms", 0),
    lockStaleMs: values.has("lock-stale-ms")
      ? numberOption("lock-stale-ms", 0) || undefined
      : undefined,
    crashOnItem: values.get("crash-on-item"),
    taskDelayMs: numberOption("task-delay-ms", 20),
  };
}

interface LogRecord {
  ts: number;
  phase: string;
  workerId: string;
  id?: string;
  index?: number;
  attempt?: number;
  error?: string;
}

async function appendExecutionLog(
  logPath: string | undefined,
  record: LogRecord,
): Promise<void> {
  if (!logPath) {
    return;
  }
  await appendFile(logPath, `${JSON.stringify(record)}\n`, "utf8");
}

type JsonItem = unknown;

async function loadItems(path: string): Promise<JsonItem[]> {
  const raw = await readFile(path, "utf8");
  const parsed = JSON.parse(raw) as unknown;
  if (Array.isArray(parsed)) {
    return parsed;
  }
  if (
    typeof parsed === "object" &&
    parsed !== null &&
    Array.isArray((parsed as { items?: unknown[] }).items)
  ) {
    return (parsed as { items: JsonItem[] }).items;
  }
  throw new Error(
    `Items file ${path} must contain a JSON array or an object with an "items" array`,
  );
}

function itemId(item: JsonItem, index: number): string {
  if (
    typeof item === "object" &&
    item !== null &&
    typeof (item as { id?: unknown }).id === "string"
  ) {
    return (item as { id: string }).id;
  }
  return String(index);
}

function delay(ms: number): Promise<void> {
  return new Promise((resolvePromise) => setTimeout(resolvePromise, ms));
}

/**
 * Built-in simulated evaluation task. Item fields:
 * - `delayMs`: extra latency per attempt;
 * - `failFirst`: fail on attempt 1;
 * - `failOnAttempt`: fail when `ctx.attempt` equals this number;
 * - `crash`: kill the process mid-request after logging the start (simulates
 *   a dropped connection / dead worker, leaving the lease to expire).
 */
function createDemoTask(
  options: CliOptions,
): EvaluationTask<JsonItem, unknown> {
  return async (ctx) => {
    const item = ctx.item as {
      delayMs?: number;
      failFirst?: boolean;
      failOnAttempt?: number;
      crash?: boolean;
      input?: unknown;
    } | null;

    const delayMs =
      typeof item?.delayMs === "number" ? item.delayMs : options.taskDelayMs;
    if (delayMs > 0) {
      await delay(delayMs);
    }

    // The crash only simulates the original worker dying on its first claim.
    // A takeover worker re-claims the same item as attempt 2 and must finish it.
    const shouldCrash =
      ctx.attempt === 1 &&
      (item?.crash === true || options.crashOnItem === ctx.id);
    if (shouldCrash) {
      await appendExecutionLog(options.executionLog, {
        ts: Date.now(),
        phase: "crash",
        workerId: ctx.workerId,
        id: ctx.id,
        index: ctx.index,
        attempt: ctx.attempt,
      });
      // Hard kill: no complete/fail/heartbeat cleanup, exactly like a worker
      // whose connection/process vanished mid-request.
      process.kill(process.pid, "SIGKILL");
      // Unreachable; keeps the promise type honest.
      await new Promise(() => undefined);
    }

    const failsOnAttempt =
      item?.failOnAttempt ?? (item?.failFirst === true ? 1 : undefined);
    if (failsOnAttempt !== undefined && ctx.attempt === failsOnAttempt) {
      throw new Error(
        `simulated transient evaluation failure for item ${ctx.id} on attempt ${ctx.attempt}`,
      );
    }

    return {
      itemId: ctx.id,
      index: ctx.index,
      attempt: ctx.attempt,
      workerId: ctx.workerId,
      input: item?.input ?? ctx.item,
      evaluatedAt: Date.now(),
    };
  };
}

async function loadUserTask(
  modulePath: string,
): Promise<EvaluationTask<JsonItem, unknown>> {
  const moduleUrl = pathToFileURL(modulePath).href;
  const module = (await import(moduleUrl)) as {
    default?: EvaluationTask<JsonItem, unknown>;
  };
  if (typeof module.default !== "function") {
    throw new Error(
      `Task module ${modulePath} must have a default export function task(ctx)`,
    );
  }
  return module.default;
}

function formatEvent(event: EvaluationWorkerEvent): string {
  switch (event.type) {
    case "worker-start":
      return `start run=${event.runId} concurrency=${event.concurrency}`;
    case "claim":
      return `claim ${event.id}#${event.index} attempt=${event.attempt}`;
    case "complete":
      return `complete ${event.id} attempt=${event.attempt}`;
    case "failure":
      return `fail ${event.id} attempt=${event.attempt} retryable=${String(event.retryable)}: ${event.error}`;
    case "claim-lost":
      return `CLAIM-LOST ${event.id} phase=${event.phase}`;
    case "error":
      return `store-error phase=${event.phase}: ${event.message}`;
    case "drain":
      return "run drained";
  }
  return "worker-event";
}

async function main(): Promise<void> {
  const options = parseArgs(process.argv.slice(2));
  const items = await loadItems(options.itemsPath);
  const userTask = options.taskModule
    ? await loadUserTask(options.taskModule)
    : createDemoTask(options);

  const store = new FileRunStateStore<unknown>({
    stateDir: options.stateDir,
    lockStaleMs: options.lockStaleMs,
  });

  const abortController = new AbortController();
  const shutdown = (signal: string): void => {
    process.stderr.write(
      `[worker ${options.workerId}] received ${signal}, stopping after current items\n`,
    );
    abortController.abort();
  };
  process.on("SIGINT", () => shutdown("SIGINT"));
  process.on("SIGTERM", () => shutdown("SIGTERM"));

  const task: EvaluationTask<JsonItem, unknown> = async (ctx) => {
    await appendExecutionLog(options.executionLog, {
      ts: Date.now(),
      phase: "start",
      workerId: ctx.workerId,
      id: ctx.id,
      index: ctx.index,
      attempt: ctx.attempt,
    });
    try {
      const result = await userTask(ctx);
      await appendExecutionLog(options.executionLog, {
        ts: Date.now(),
        phase: "ok",
        workerId: ctx.workerId,
        id: ctx.id,
        attempt: ctx.attempt,
      });
      return result;
    } catch (error) {
      await appendExecutionLog(options.executionLog, {
        ts: Date.now(),
        phase: "error",
        workerId: ctx.workerId,
        id: ctx.id,
        attempt: ctx.attempt,
        error: error instanceof Error ? error.message : String(error),
      });
      throw error;
    }
  };

  const summary = await runEvaluationWorker<JsonItem, unknown>({
    store,
    items,
    task,
    runId: options.runId,
    workerId: options.workerId,
    getItemId: itemId,
    concurrency: options.concurrency,
    leaseMs: options.leaseMs,
    heartbeatIntervalMs: options.heartbeatIntervalMs,
    idlePollIntervalMs: options.pollMs,
    maxAttempts: options.maxAttempts,
    retryBackoffMs: options.retryBackoffMs,
    signal: abortController.signal,
    onEvent: (event) => {
      process.stderr.write(
        `[worker ${options.workerId}] ${formatEvent(event)}\n`,
      );
    },
  });

  process.stdout.write(
    `${JSON.stringify({ ok: true, runId: options.runId, ...summary })}\n`,
  );
}

main().catch((error: unknown) => {
  process.stderr.write(
    `[worker-cli] fatal: ${error instanceof Error ? (error.stack ?? error.message) : String(error)}\n`,
  );
  process.exit(1);
});
