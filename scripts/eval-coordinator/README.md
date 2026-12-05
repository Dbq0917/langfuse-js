# Coordinated evaluation workers

Scheduling layer for nightly evaluation runs over hundreds of data items when
one process is too slow and the work is split across two (or more) worker
processes.

The scheduling kernel lives in the universal `@langfuse/client` package
(`packages/client/src/experiment/coordination/`): a store-agnostic state
machine, `RunStateStore` abstraction, in-memory store and the worker loop.
This directory adds the Node-specific durable piece:

- `file-run-state-store.ts` — `FileRunStateStore`: shared `state.json` with
  atomic temp+rename writes, a `mkdir`-based cross-process lock with stale-lock
  takeover, and one result marker file per item under `results/`.
- `worker-cli.ts` — worker process entry. It claims items from the shared run,
  heartbeats leases, runs your task (or the built-in simulated task), and
  records completion/failure markers.
- `demo-two-workers.ts` — self-contained end-to-end scenario with real child
  processes and assertions (duplicate-free partition, crash takeover, failed
  retry, resume skip, default single-process path).

## Guarantees

- Each item is claimable by at most one worker at a time. Claim selection and
  state updates run inside the exclusive lock; every claim gets a unique
  fencing token.
- Completed items are terminal markers. A later launch (same `--state-dir` and
  `--run-id`) claims nothing for them and never re-runs the task.
- A worker that dies or loses its connection leaves a `claimed` item with an
  expiring lease. After `--lease-ms` the item becomes claimable again and
  another worker takes it over as a new attempt. The dead worker's late
  completion is rejected by token fencing and cannot overwrite the new
  result.
- A failed task records the item as `failed` (never `completed`). It stays
  retryable (with optional `--max-attempts` dead-letter and
  `--retry-backoff-ms`); `store.requeueFailed()` makes dead-lettered items
  eligible again.
- With no shared store configured, `runCoordinatedEvaluation` uses a fresh
  in-memory store and one worker — the original single-process behavior. The
  existing `LangfuseClient.experiment.run` path is unchanged.

## Run the built-in scenario

```bash
pnpm exec tsx scripts/eval-coordinator/demo-two-workers.ts
```

It creates a temporary state directory, spawns worker A which is killed
mid-request on `crash-001`, spawns worker B which takes over, then spawns two
resume workers that skip everything. It prints `DEMO OK` and exits non-zero
if an invariant is violated.

## Run your own two workers

Create an items JSON file (a JSON array, or `{ "items": [...] }`). Object
items may carry an `id` string used as the stable item id; otherwise the
array index is used.

```bash
cat > items.json <<'JSON'
[
  { "id": "row-0001", "input": "..." },
  { "id": "row-0002", "input": "..." }
]
JSON

# Terminal 1
pnpm exec tsx scripts/eval-coordinator/worker-cli.ts \
  --state-dir ./eval-run --run-id nightly-2026-12-06 \
  --worker-id worker-1 --items ./items.json \
  --task-module ./my-eval-task.ts \
  --lease-ms 30000 --heartbeat-ms 10000 --concurrency 4

# Terminal 2 (same directory and run id)
pnpm exec tsx scripts/eval-coordinator/worker-cli.ts \
  --state-dir ./eval-run --run-id nightly-2026-12-06 \
  --worker-id worker-2 --items ./items.json \
  --task-module ./my-eval-task.ts \
  --lease-ms 30000 --heartbeat-ms 10000 --concurrency 4
```

The task module must have a default export:

```ts
import type { EvaluationTask } from "@langfuse/client";

const task: EvaluationTask<{ id: string; input: string }, unknown> = async ({
  item,
  attempt,
  signal,
}) => {
  // Your model/evaluation call here. Honor `signal` for cancellation.
  return { evaluated: true, echo: item.input, attempt };
};

export default task;
```

Useful flags:

| Flag                 | Default            | Purpose                                                   |
| -------------------- | ------------------ | --------------------------------------------------------- |
| `--state-dir`        | required           | Shared directory for `state.json`, lock and `results/`    |
| `--run-id`           | generated          | Round identity; all workers of one round must match       |
| `--worker-id`        | `cli-<pid>`        | Lease owner identity for logs and result provenance       |
| `--items`            | required           | JSON file with the item list                              |
| `--task-module`      | built-in demo task | TS/JS module with a default task function                 |
| `--execution-log`    | none               | Append-only JSONL of task starts/ok/error/crash records   |
| `--concurrency`      | `1`                | Claim/process slots inside this worker process            |
| `--lease-ms`         | `30000`            | Lease duration; expired claims become takeover candidates |
| `--heartbeat-ms`     | `lease/3`          | Lease renewal interval while a task is in flight          |
| `--poll-ms`          | `50`               | Idle polling interval when nothing is claimable           |
| `--max-attempts`     | unlimited          | Dead-letter an item after this many attempts              |
| `--retry-backoff-ms` | `0`                | Delay before a failed item is reclaimed                   |
| `--lock-stale-ms`    | `30000`            | Lock age after which a dead holder's lock is reclaimed    |

The worker prints one JSON summary line on stdout when the round drains;
progress events go to stderr. Send `SIGINT`/`SIGTERM` for a graceful stop
(current items finish, no new claims start); a hard kill leaves the lease to
expire and be taken over.

## Use the kernel from TypeScript

```ts
import {
  InMemoryRunStateStore,
  runEvaluationWorker,
  runCoordinatedEvaluation,
} from "@langfuse/client";

// Single process, no coordination config:
const result = await runCoordinatedEvaluation({
  items: rows,
  task: async ({ item }) => evaluate(item),
});

// Multiple workers against any RunStateStore (e.g. the file store, a Redis
// store, or a Langfuse-backed store you implement):
await runEvaluationWorker({
  store: mySharedStore,
  runId: "nightly-2026-12-06",
  workerId: process.env.WORKER_ID ?? "worker-1",
  items: rows,
  getItemId: (row) => row.id,
  task: async ({ item, attempt, signal }) =>
    evaluate(item, { attempt, signal }),
  leaseMs: 30_000,
});
```

The `RunStateStore` interface has three hooks (`readState`, `writeState`,
`withLock`); implement it over Redis, SQLite or an object store to coordinate
workers across machines. The file store in this directory is the reference
local-filesystem implementation.
