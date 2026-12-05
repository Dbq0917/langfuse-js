import { spawn } from "node:child_process";
import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import path from "node:path";
import { fileURLToPath } from "node:url";

import { afterAll, describe, expect, it } from "vitest";

const testDir = path.dirname(fileURLToPath(import.meta.url));
const repoRoot = path.resolve(testDir, "../../..");
const tsxCli = path.join(repoRoot, "node_modules/tsx/dist/cli.mjs");
const workerCli = path.join(repoRoot, "scripts/eval-coordinator/worker-cli.ts");

const tempDirs: string[] = [];

afterAll(() => {
  for (const dir of tempDirs.splice(0)) {
    rmSync(dir, { recursive: true, force: true });
  }
});

interface SpawnResult {
  code: number | null;
  signal: NodeJS.Signals | null;
  stdout: string;
  stderr: string;
  summary?: { claims?: number; completed?: number };
}

function runWorker(args: string[], timeoutMs = 60_000): Promise<SpawnResult> {
  return new Promise((resolve, reject) => {
    const child = spawn(process.execPath, [tsxCli, workerCli, ...args], {
      cwd: repoRoot,
      env: { ...process.env, FORCE_COLOR: "0" },
      stdio: ["ignore", "pipe", "pipe"],
    });
    let stdout = "";
    let stderr = "";
    child.stdout?.on("data", (chunk: Buffer) => {
      stdout += chunk.toString();
    });
    child.stderr?.on("data", (chunk: Buffer) => {
      stderr += chunk.toString();
    });

    const timer = setTimeout(() => {
      child.kill("SIGKILL");
      reject(
        new Error(
          `worker timed out after ${timeoutMs}ms\n${stderr.slice(-2000)}`,
        ),
      );
    }, timeoutMs);
    timer.unref?.();

    child.on("error", (error) => {
      clearTimeout(timer);
      reject(error);
    });
    child.on("exit", (code, signal) => {
      clearTimeout(timer);
      const lastLine = stdout
        .trim()
        .split("\n")
        .map((line) => line.trim())
        .filter(Boolean)
        .pop();
      let summary: SpawnResult["summary"];
      if (lastLine) {
        try {
          const parsed = JSON.parse(lastLine) as SpawnResult["summary"] & {
            ok?: boolean;
          };
          if (parsed.ok) {
            summary = { claims: parsed.claims, completed: parsed.completed };
          }
        } catch {
          // Not a JSON summary.
        }
      }
      resolve({ code, signal, stdout, stderr, summary });
    });
  });
}

function makeWorkDir(prefix: string): string {
  const dir = mkdtempSync(path.join(tmpdir(), prefix));
  tempDirs.push(dir);
  return dir;
}

interface LogRecord {
  phase: string;
  workerId: string;
  id?: string;
  attempt?: number;
}

function readLog(logPath: string): LogRecord[] {
  return readFileSync(logPath, "utf8")
    .trim()
    .split("\n")
    .filter(Boolean)
    .map((line) => JSON.parse(line) as LogRecord);
}

function readState(stateFile: string): {
  order: string[];
  items: Record<
    string,
    {
      status: string;
      attempts: number;
      result?: { workerId?: string; attempt?: number };
    }
  >;
} {
  return JSON.parse(readFileSync(stateFile, "utf8")) as ReturnType<
    typeof readState
  >;
}

async function waitForCrashRecord(
  logPath: string,
  timeoutMs = 10_000,
): Promise<void> {
  const deadline = Date.now() + timeoutMs;
  while (Date.now() < deadline) {
    try {
      if (readLog(logPath).some((record) => record.phase === "crash")) {
        return;
      }
    } catch {
      // Log not ready.
    }
    await new Promise((resolve) => setTimeout(resolve, 25));
  }
  throw new Error("timed out waiting for crash marker");
}

describe("multi-process coordination via worker CLI", () => {
  it("partitions items across two real processes and skips them on resume", async () => {
    const workDir = makeWorkDir("coord-mp-partition-");
    const stateDir = path.join(workDir, "run");
    const itemsPath = path.join(workDir, "items.json");
    const logPath = path.join(workDir, "exec.jsonl");
    const items = Array.from({ length: 16 }, (_, index) => ({
      id: `p-${String(index).padStart(2, "0")}`,
      delayMs: 1,
    }));
    writeFileSync(itemsPath, JSON.stringify(items), "utf8");

    const baseArgs = [
      "--state-dir",
      stateDir,
      "--run-id",
      "mp-partition",
      "--items",
      itemsPath,
      "--execution-log",
      logPath,
      "--lease-ms",
      "10000",
      "--poll-ms",
      "10",
    ];

    const [workerA, workerB] = await Promise.all([
      runWorker([...baseArgs, "--worker-id", "mp-a"]),
      runWorker([...baseArgs, "--worker-id", "mp-b"]),
    ]);

    expect(workerA.code, workerA.stderr.slice(-1500)).toBe(0);
    expect(workerB.code, workerB.stderr.slice(-1500)).toBe(0);
    expect(
      (workerA.summary?.completed ?? 0) + (workerB.summary?.completed ?? 0),
    ).toBe(16);

    const state = readState(path.join(stateDir, "state.json"));
    expect(state.order).toHaveLength(16);
    for (const id of state.order) {
      expect(state.items[id].status, `${id} should be completed`).toBe(
        "completed",
      );
    }

    const starts = readLog(logPath).filter(
      (record) => record.phase === "start",
    );
    const startCounts = new Map<string, number>();
    for (const record of starts) {
      startCounts.set(record.id!, (startCounts.get(record.id!) ?? 0) + 1);
    }
    expect(startCounts.size).toBe(16);
    for (const [id, count] of startCounts) {
      expect(count, `${id} started ${count} times`).toBe(1);
    }

    // Resume with two fresh processes against the same round.
    const logLinesBefore = readFileSync(logPath, "utf8")
      .trim()
      .split("\n").length;
    const [resumeA, resumeB] = await Promise.all([
      runWorker([...baseArgs, "--worker-id", "mp-resume-a"]),
      runWorker([...baseArgs, "--worker-id", "mp-resume-b"]),
    ]);
    expect(resumeA.code).toBe(0);
    expect(resumeB.code).toBe(0);
    expect(resumeA.summary?.claims).toBe(0);
    expect(resumeB.summary?.claims).toBe(0);
    const logLinesAfter = readFileSync(logPath, "utf8")
      .trim()
      .split("\n").length;
    expect(logLinesAfter).toBe(logLinesBefore);
  }, 90_000);

  it("takes over a crashed process's expired claim without duplicating results", async () => {
    const workDir = makeWorkDir("coord-mp-takeover-");
    const stateDir = path.join(workDir, "run");
    const itemsPath = path.join(workDir, "items.json");
    const logPath = path.join(workDir, "exec.jsonl");
    const items = [
      { id: "crash-x", crash: true, delayMs: 120 },
      ...Array.from({ length: 6 }, (_, index) => ({
        id: `normal-${index}`,
        delayMs: 1,
      })),
    ];
    writeFileSync(itemsPath, JSON.stringify(items), "utf8");

    const crasher = runWorker(
      [
        "--state-dir",
        stateDir,
        "--run-id",
        "mp-takeover",
        "--worker-id",
        "mp-crasher",
        "--items",
        itemsPath,
        "--execution-log",
        logPath,
        "--lease-ms",
        "400",
        "--heartbeat-ms",
        "60000",
        "--poll-ms",
        "10",
        "--crash-on-item",
        "crash-x",
      ],
      30_000,
    );

    await waitForCrashRecord(logPath);
    const crasherResult = await crasher;
    expect(
      crasherResult.code === 137 || crasherResult.signal === "SIGKILL",
      `crasher should die by SIGKILL (code=${String(crasherResult.code)}, signal=${String(crasherResult.signal)}), stderr=${crasherResult.stderr.slice(-800)}`,
    ).toBe(true);

    const survivor = await runWorker(
      [
        "--state-dir",
        stateDir,
        "--run-id",
        "mp-takeover",
        "--worker-id",
        "mp-survivor",
        "--items",
        itemsPath,
        "--execution-log",
        logPath,
        "--lease-ms",
        "400",
        "--heartbeat-ms",
        "120",
        "--poll-ms",
        "10",
      ],
      60_000,
    );
    expect(survivor.code, survivor.stderr.slice(-2000)).toBe(0);
    expect(survivor.summary?.completed).toBe(7);

    const state = readState(path.join(stateDir, "state.json"));
    expect(
      state.order.every((id) => state.items[id].status === "completed"),
    ).toBe(true);
    const crashItem = state.items["crash-x"];
    expect(crashItem.result?.workerId).toBe("mp-survivor");
    expect(crashItem.attempts).toBe(2);

    const records = readLog(logPath);
    const crashStarts = records.filter(
      (record) => record.phase === "start" && record.id === "crash-x",
    );
    expect(crashStarts.map((record) => record.workerId).sort()).toEqual([
      "mp-crasher",
      "mp-survivor",
    ]);
    const crashOk = records.filter(
      (record) => record.phase === "ok" && record.id === "crash-x",
    );
    expect(crashOk).toHaveLength(1);
    expect(crashOk[0].workerId).toBe("mp-survivor");
  }, 90_000);
});
