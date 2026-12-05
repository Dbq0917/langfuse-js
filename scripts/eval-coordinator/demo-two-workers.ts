/**
 * End-to-end scenario for coordinated evaluation scheduling.
 *
 * Spawns real worker *processes* against one shared file state directory and
 * verifies the whole story from the task:
 *
 * 1. Two workers share one round: every data item is evaluated exactly once
 *    to completion (no duplicate results).
 * 2. A worker that dies mid-request (SIGKILL after claiming `crash-001`)
 *    leaves an unexpired... expired lease; the surviving worker takes the
 *    item over after the lease expires and writes the final result. The dead
 *    worker never settles, so results never cross or overwrite.
 * 3. An item whose first attempt fails (`retry-002`) is recorded failed (not
 *    completed) and is retried successfully.
 * 4. A second launch of two workers against the same round skips every
 *    completed marker: no task runs at all on resume.
 * 5. With no coordination store, `runCoordinatedEvaluation` runs the original
 *    single-process path over the whole list exactly once.
 *
 * Run:
 *   pnpm exec tsx scripts/eval-coordinator/demo-two-workers.ts
 *
 * Exits non-zero if any invariant is violated.
 */

import { spawn } from "node:child_process";
import { mkdtempSync, readFileSync, readdirSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

import { runCoordinatedEvaluation } from "../../packages/client/src/experiment/coordination/worker.js";

const scriptDir = path.dirname(fileURLToPath(import.meta.url));
const repoRoot = path.resolve(scriptDir, "../..");
const tsxCli = path.join(repoRoot, "node_modules/tsx/dist/cli.mjs");
const workerCli = path.join(scriptDir, "worker-cli.ts");

interface DemoItem {
  id: string;
  input: string;
  delayMs?: number;
  failFirst?: boolean;
  crash?: boolean;
}

interface LogRecord {
  ts: number;
  phase: string;
  workerId: string;
  id?: string;
  attempt?: number;
  error?: string;
}

interface ChildResult {
  code: number | null;
  signal: NodeJS.Signals | null;
  stdout: string;
  stderr: string;
  summary?: Record<string, unknown>;
}

const failures: string[] = [];

function check(condition: boolean, message: string): void {
  if (condition) {
    console.log(`  PASS  ${message}`);
  } else {
    failures.push(message);
    console.error(`  FAIL  ${message}`);
  }
}

function sleep(ms: number): Promise<void> {
  return new Promise((resolve) => setTimeout(resolve, ms));
}

function spawnWorker(
  label: string,
  args: string[],
): { child: ReturnType<typeof spawn>; done: Promise<ChildResult> } {
  const child = spawn(process.execPath, [tsxCli, workerCli, ...args], {
    cwd: repoRoot,
    env: { ...process.env, FORCE_COLOR: "0" },
    stdio: ["ignore", "pipe", "pipe"],
  });

  let stdout = "";
  let stderr = "";
  child.stdout?.on("data", (chunk: Buffer) => {
    const text = chunk.toString();
    stdout += text;
    process.stdout.write(`[${label}] ${text}`);
  });
  child.stderr?.on("data", (chunk: Buffer) => {
    const text = chunk.toString();
    stderr += text;
    process.stderr.write(`[${label}] ${text}`);
  });

  const done = new Promise<ChildResult>((resolve) => {
    const timer = setTimeout(() => {
      child.kill("SIGKILL");
      resolve({ code: null, signal: "SIGKILL", stdout, stderr });
    }, 90_000);
    timer.unref?.();
    child.on("exit", (code, signal) => {
      clearTimeout(timer);
      const lastLine = stdout
        .trim()
        .split("\n")
        .map((line) => line.trim())
        .filter(Boolean)
        .pop();
      let summary: Record<string, unknown> | undefined;
      if (lastLine) {
        try {
          const parsed = JSON.parse(lastLine) as Record<string, unknown>;
          if (parsed.ok === true) {
            summary = parsed;
          }
        } catch {
          // Last stdout line was not a summary.
        }
      }
      resolve({ code, signal, stdout, stderr, summary });
    });
  });

  return { child, done };
}

async function waitForLogRecord(
  logPath: string,
  predicate: (record: LogRecord) => boolean,
  timeoutMs = 10_000,
): Promise<LogRecord | null> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      const lines = readFileSync(logPath, "utf8")
        .trim()
        .split("\n")
        .filter(Boolean);
      for (const line of lines.reverse()) {
        try {
          const record = JSON.parse(line) as LogRecord;
          if (predicate(record)) {
            return record;
          }
        } catch {
          // Partial line while the worker is appending.
        }
      }
    } catch {
      // Log file not created yet.
    }
    await sleep(25);
  }
  return null;
}

function readLog(logPath: string): LogRecord[] {
  try {
    return readFileSync(logPath, "utf8")
      .trim()
      .split("\n")
      .filter(Boolean)
      .map((line) => JSON.parse(line) as LogRecord);
  } catch {
    return [];
  }
}

function readState<T>(stateFile: string): T {
  return JSON.parse(readFileSync(stateFile, "utf8")) as T;
}

async function main(): Promise<void> {
  const workDir = mkdtempSync(path.join(tmpdir(), "langfuse-eval-coord-"));
  const stateDir = path.join(workDir, "run-state");
  const itemsPath = path.join(workDir, "items.json");
  const logPath = path.join(workDir, "executions.jsonl");
  const runId = "nightly-demo-2026-12-06";

  const items: DemoItem[] = [
    {
      id: "crash-001",
      input: "worker connection dropped mid-request",
      crash: true,
      delayMs: 150,
    },
    {
      id: "retry-002",
      input: "transient API failure",
      failFirst: true,
      delayMs: 10,
    },
    ...Array.from({ length: 10 }, (_, index) => ({
      id: `data-${String(index + 3).padStart(3, "0")}`,
      input: `dataset row ${index + 3}`,
      delayMs: 5,
    })),
  ];
  writeFileSync(itemsPath, `${JSON.stringify(items, null, 2)}\n`, "utf8");

  console.log(`\n== Coordinated evaluation demo ==`);
  console.log(`work dir: ${workDir}`);
  console.log(`items:    ${items.length}`);

  // ---------------------------------------------------------------------------
  // Phase 0: default (no coordination) stays the single-process behavior.
  // ---------------------------------------------------------------------------
  console.log(
    `\n-- Phase 0: default single-process path (no store configured) --`,
  );
  let defaultCalls = 0;
  const defaultResult = await runCoordinatedEvaluation<
    { n: number },
    { n: number; doubled: number }
  >({
    items: Array.from({ length: 5 }, (_, n) => ({ n })),
    task: async ({ item }) => {
      defaultCalls += 1;
      return { n: item.n, doubled: item.n * 2 };
    },
  });
  check(
    defaultCalls === 5,
    `default path evaluates every item once (calls=${defaultCalls})`,
  );
  check(
    defaultResult.results.length === 5,
    `default path returns 5 results (got ${defaultResult.results.length})`,
  );
  check(
    defaultResult.results.map((entry) => entry.result.doubled).join(",") ===
      "0,2,4,6,8",
    "default path preserves input order and results",
  );

  // ---------------------------------------------------------------------------
  // Phase 1: worker A claims the crash item and dies mid-request.
  // ---------------------------------------------------------------------------
  console.log(`\n-- Phase 1: worker-A starts and dies on crash-001 --`);
  const workerA = spawnWorker("A", [
    "--state-dir",
    stateDir,
    "--run-id",
    runId,
    "--worker-id",
    "worker-A",
    "--items",
    itemsPath,
    "--execution-log",
    logPath,
    "--lease-ms",
    "1500",
    "--heartbeat-ms",
    "60000",
    "--poll-ms",
    "30",
    "--crash-on-item",
    "crash-001",
  ]);

  const crashRecord = await waitForLogRecord(
    logPath,
    (record) => record.phase === "crash" && record.id === "crash-001",
  );
  check(
    crashRecord !== null,
    "worker-A wrote a crash marker for crash-001 before dying",
  );
  const resultA = await workerA.done;
  check(
    resultA.signal === "SIGKILL" || resultA.code === 137,
    `worker-A was killed mid-request (code=${String(resultA.code)}, signal=${String(resultA.signal)})`,
  );

  // ---------------------------------------------------------------------------
  // Phase 2: worker B joins the same round and finishes everything, including
  // the expired lease takeover of crash-001 and the retry of retry-002.
  // ---------------------------------------------------------------------------
  console.log(`\n-- Phase 2: worker-B joins the shared round --`);
  const workerB = spawnWorker("B", [
    "--state-dir",
    stateDir,
    "--run-id",
    runId,
    "--worker-id",
    "worker-B",
    "--items",
    itemsPath,
    "--execution-log",
    logPath,
    "--lease-ms",
    "800",
    "--heartbeat-ms",
    "250",
    "--poll-ms",
    "20",
    "--retry-backoff-ms",
    "0",
  ]);
  const resultB = await workerB.done;
  check(
    resultB.code === 0,
    `worker-B exited cleanly (code=${String(resultB.code)})`,
  );
  check(
    resultB.summary?.completed === items.length,
    `worker-B completed all ${items.length} items (summary completed=${String(resultB.summary?.completed)})`,
  );

  const state = readState<{
    runId: string;
    order: string[];
    items: Record<
      string,
      {
        status: string;
        attempts: number;
        result?: { workerId?: string; attempt?: number };
        resultRef?: string;
        error?: unknown;
      }
    >;
  }>(path.join(stateDir, "state.json"));

  check(
    state.runId === runId,
    "both workers share the same run id in state.json",
  );
  const completedIds = state.order.filter(
    (id) => state.items[id].status === "completed",
  );
  check(
    completedIds.length === items.length,
    `all ${items.length} items marked completed (got ${completedIds.length})`,
  );
  check(
    state.order.every((id) => state.items[id].result !== undefined),
    "every completed item carries its result marker",
  );

  const crashItem = state.items["crash-001"];
  check(
    crashItem?.status === "completed" &&
      crashItem.result?.workerId === "worker-B",
    `crash-001 was taken over and completed by worker-B (result worker=${String(crashItem?.result?.workerId)})`,
  );
  check(
    (crashItem?.attempts ?? 0) >= 2,
    `crash-001 records takeover attempt count (attempts=${String(crashItem?.attempts)})`,
  );

  const retryItem = state.items["retry-002"];
  check(
    retryItem?.status === "completed" && retryItem.result?.attempt === 2,
    `retry-002 failed once, was not marked completed, then succeeded on attempt 2 (final attempt=${String(retryItem?.result?.attempt)})`,
  );

  const resultFiles = readdirSync(path.join(stateDir, "results")).filter(
    (name) => name.endsWith(".json"),
  );
  check(
    resultFiles.length === items.length,
    `one result marker file per item (files=${resultFiles.length})`,
  );
  const crashResultFile = resultFiles.find((name) =>
    name.includes("crash-001"),
  );
  const crashFilePayload = crashResultFile
    ? (readState(path.join(stateDir, "results", crashResultFile)) as {
        result?: { workerId?: string };
      })
    : null;
  check(
    crashFilePayload?.result?.workerId === "worker-B",
    "crash-001 result file contains worker-B's result, not the dead worker's",
  );

  const records = readLog(logPath);
  const okByItem = new Map<string, LogRecord[]>();
  const startsByItem = new Map<string, LogRecord[]>();
  for (const record of records) {
    if (!record.id) {
      continue;
    }
    if (record.phase === "ok") {
      okByItem.set(record.id, [...(okByItem.get(record.id) ?? []), record]);
    }
    if (record.phase === "start") {
      startsByItem.set(record.id, [
        ...(startsByItem.get(record.id) ?? []),
        record,
      ]);
    }
  }
  const duplicateCompletions = [...okByItem.entries()].filter(
    ([, oks]) => oks.length !== 1,
  );
  check(
    duplicateCompletions.length === 0,
    `each item has exactly one successful completion (duplicates: ${duplicateCompletions.map(([id]) => id).join(",") || "none"})`,
  );
  const crashStarts = startsByItem.get("crash-001") ?? [];
  check(
    crashStarts.some((record) => record.workerId === "worker-A") &&
      crashStarts.some((record) => record.workerId === "worker-B"),
    `crash-001 has in-flight starts from both workers (A=${crashStarts.map((r) => r.workerId).join(",")})`,
  );
  const retryErrors = records.filter(
    (record) => record.phase === "error" && record.id === "retry-002",
  );
  check(
    retryErrors.length === 1,
    `retry-002 has exactly one recorded failure (errors=${retryErrors.length})`,
  );

  // ---------------------------------------------------------------------------
  // Phase 3: resume with two fresh workers on the same round -> all skipped.
  // ---------------------------------------------------------------------------
  console.log(
    `\n-- Phase 3: resume round with two workers, completed markers must skip --`,
  );
  const logLinesBeforeResume = readFileSync(logPath, "utf8")
    .trim()
    .split("\n")
    .filter(Boolean).length;
  const workerC = spawnWorker("C", [
    "--state-dir",
    stateDir,
    "--run-id",
    runId,
    "--worker-id",
    "worker-C",
    "--items",
    itemsPath,
    "--execution-log",
    logPath,
    "--poll-ms",
    "20",
  ]);
  const workerD = spawnWorker("D", [
    "--state-dir",
    stateDir,
    "--run-id",
    runId,
    "--worker-id",
    "worker-D",
    "--items",
    itemsPath,
    "--execution-log",
    logPath,
    "--poll-ms",
    "20",
  ]);
  const [resultC, resultD] = await Promise.all([workerC.done, workerD.done]);
  check(
    resultC.code === 0 && resultD.code === 0,
    "resume workers C and D both exit cleanly",
  );
  check(
    resultC.summary?.claims === 0 && resultD.summary?.claims === 0,
    `resume workers claim nothing (C claims=${String(resultC.summary?.claims)}, D claims=${String(resultD.summary?.claims)})`,
  );
  await sleep(100);
  const logLinesAfterResume = readFileSync(logPath, "utf8")
    .trim()
    .split("\n")
    .filter(Boolean).length;
  check(
    logLinesAfterResume === logLinesBeforeResume,
    `no evaluation task ran on resume (log lines ${logLinesBeforeResume} -> ${logLinesAfterResume})`,
  );

  // ---------------------------------------------------------------------------
  // Summary
  // ---------------------------------------------------------------------------
  console.log(
    `\n== Scenario records: ${records.length} execution log lines ==`,
  );
  console.log(`State directory preserved at: ${stateDir}`);

  if (failures.length > 0) {
    console.error(
      `\nDEMO FAILED with ${failures.length} violated invariant(s):`,
    );
    for (const message of failures) {
      console.error(`  - ${message}`);
    }
    process.exit(1);
  }
  console.log(
    "\nDEMO OK: shared round has no duplicates, crashed claim was taken over,",
  );
  console.log(
    "failed item retried, completed items skipped on resume, default path unchanged.",
  );
}

main().catch((error: unknown) => {
  console.error("demo crashed:", error);
  process.exit(1);
});
