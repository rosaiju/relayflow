# RelayFlow architecture and specification

Version 1.5. This document is the agreed contract for the engine, the API, the
tests, and the dashboard. If code disagrees with this document, one of them is a
bug; fix the code or amend this document deliberately (and note it in the
changelog at the bottom).

RelayFlow is an educational, single-cluster durable workflow engine. It is
**not production software**: there is no authentication, no multi-tenant
isolation, and it has been exercised only on the environments listed in
`STATUS.md`.

## 1. Processes

```
 browser ──HTTP──▶ dashboard (nginx: static React build, proxies /api)
                         │
                         ▼
                   api (FastAPI) ──────────┐
                                           │  SQL (short transactions)
 worker-a ─┐                               ▼
 worker-b ─┼──────────────────────▶  PostgreSQL  (database "relayflow")
 scheduler ┘
     │
     └── notify task ──HTTP──▶ mocknotify ──▶ its own PostgreSQL server (mocknotify-db)
```

| Process      | Module                         | Responsibility |
|--------------|--------------------------------|----------------|
| `api`        | `relayflow.api.app`            | Validates and records definitions and runs; reads state; requests cancel/retry. **Never executes tasks.** |
| `worker`     | `relayflow.worker.main`        | Claims ready tasks, executes registered handlers in a bounded thread pool, heartbeats leases, reports results. Any number of worker processes may run. |
| `scheduler`  | `relayflow.scheduler.main`     | Recovery loop: expires lapsed leases and enforces timeouts as a backstop. Worker staleness is derived at read time. More than one may run safely. |
| `mocknotify` | `mocknotify.app`               | Independent mock "notification service" with its own database and idempotency records. |
| `dashboard`  | `frontend/`                    | React + TypeScript UI that polls the API. |

PostgreSQL is the only coordination mechanism (tables, row locks, advisory locks, and
since 1.5 `NOTIFY` as a wake-up hint, 6.11). There is no in-memory queue,
broker, or shared file system. Every process can be killed at any time; all
durable state is in PostgreSQL.

## 2. Database access model

* **Synchronous** SQLAlchemy 2.0 **Core** (not ORM sessions) over psycopg 3.
  Every engine operation is a function that opens one connection from the pool,
  runs exactly one short transaction (`with engine.begin() as conn:`), and
  returns plain dataclasses. Connections are never shared between threads; each
  worker thread / heartbeat thread / request handler checks out its own.
* Isolation level: READ COMMITTED (PostgreSQL default). Correctness comes from
  explicit row locks (`FOR UPDATE`, `FOR UPDATE SKIP LOCKED`), guarded
  `UPDATE ... WHERE <expected state>` statements, and database constraints.
* **No transaction is held open while a task handler runs.** A task execution
  is bracketed by two independent short transactions: *claim* and *report*.
* **All lease and timing decisions use PostgreSQL time** (`now()`, which is the
  transaction start time; transactions are short so this is accurate to
  milliseconds). Worker clocks are used only for local fail-safe deadlines
  (section 7.3), never to decide ownership in the database.

### 2.1 Lock ordering

To avoid deadlocks every transaction that locks more than one kind of row locks
in this order: **run → task → attempt**. The claim transaction locks only a
task row (with `SKIP LOCKED`) and inserts an attempt; it never waits on a run
lock. Run-level transitions (complete, fail, expire, cancel, retry) first take
`SELECT ... FROM runs WHERE id = :run_id FOR UPDATE`. That per-run lock
serializes all state transitions within one run (preventing, for example, two
sibling tasks completing concurrently and both failing to see that their shared
child became ready). Different runs proceed fully in parallel.

**Lock mode.** All row locks use `FOR NO KEY UPDATE` (never `FOR UPDATE`). Inserting a
row with a foreign key takes `FOR KEY SHARE` on the referenced row; `FOR UPDATE` would
conflict with it, so a claim inserting an attempt (FK → runs) would wait on — and could
deadlock with — a run-level transition such as cancel. `FOR NO KEY UPDATE` still
serializes run transitions against each other but does not conflict with FK checks. No
code path updates key columns. (Found by the independent test suite:
`tests/correctness/test_lock_ordering.py`.)

## 3. Data model

All ids are UUIDs except `workflow_definitions.id` (bigint) and `events.id`
(bigint). All timestamps are `timestamptz` set by PostgreSQL.

### workflow_definitions
| column | notes |
|---|---|
| id | bigserial PK |
| name, version | `UNIQUE (name, version)`; version ≥ 1 |
| spec | jsonb, validated definition (section 4) |
| created_at | |

Rows are immutable: a trigger rejects `UPDATE`.

### runs
| column | notes |
|---|---|
| id | uuid PK |
| workflow_name, workflow_version | copied from the definition |
| definition_id | FK → workflow_definitions |
| definition_snapshot | jsonb **immutable** copy of the spec at submission (trigger rejects changes) |
| input | jsonb, bounded (64 KiB serialized) |
| status | `running`, `cancelling`, `succeeded`, `failed`, `cancelled` (CHECK) |
| idempotency_key | text, nullable, `UNIQUE` |
| request_hash | text, SHA-256 of canonical JSON of `(workflow_name, resolved version, input)` |
| manual_retry_count | int ≥ 0 |
| cancel_requested_at | nullable |
| error | short summary of the first terminal task failure, nullable |
| created_at, updated_at, finished_at | `finished_at` non-null iff status is terminal (CHECK) |

### tasks
| column | notes |
|---|---|
| id | uuid PK |
| run_id | FK → runs; `UNIQUE (run_id, task_key)` |
| task_key, task_type | from the snapshot |
| depends_on | text[] of task keys |
| status | `pending`, `queued`, `running`, `succeeded`, `failed`, `blocked`, `cancelled` (CHECK) |
| input | jsonb, materialized when the task becomes `queued` (section 6.2) |
| output | jsonb; CHECK: `status <> 'succeeded' OR output IS NOT NULL` |
| max_attempts, timeout_seconds, backoff_base_seconds, backoff_max_seconds | retry policy, from the snapshot |
| attempt_count | total attempts ever started (used for `attempt_number`) |
| failure_count | failures counted against `max_attempts` since the last manual retry |
| available_at | earliest time the task may be claimed (backoff); meaningful when `queued` |
| current_attempt_id | the running attempt; CHECK: `(status = 'running') = (current_attempt_id IS NOT NULL)` |
| last_error | latest error text |
| resource | nullable; only a worker holding this resource may claim the task (7.1, 1.3) |
| affinity_group | nullable; the task's `group` (e.g. a model); claims prefer the worker's last group (6.3, 1.3) |
| created_at, updated_at, queued_at, finished_at | |

### attempts
| column | notes |
|---|---|
| id | uuid PK |
| task_id, run_id | FKs |
| attempt_number | `UNIQUE (task_id, attempt_number)` |
| worker_id | the worker that claimed it |
| lease_token | uuid, `UNIQUE`; the ownership token |
| status | `running`, `succeeded`, `failed`, `timed_out`, `lease_expired`, `cancelled`, `released` (CHECK) |
| started_at, heartbeat_at, lease_expires_at, finished_at | |
| error | text |

Partial unique index: `UNIQUE (task_id) WHERE status = 'running'` — **at most one
running attempt per task is enforced by PostgreSQL.** Attempt rows are never
deleted; manual retry keeps them.

### workers
`id` (text, e.g. `worker-a:host:pid:uuid8`), `hostname`, `pid`, `concurrency`,
`status` (`active`, `stopping`, `stopped`), `started_at`, `last_heartbeat_at`,
`in_flight`, `resources` (text[], 1.3). Health is derived: a worker is *stale* when
`now() - last_heartbeat_at > lease_seconds`.

### bench_results, bench_scores (1.3)
Benchmark results; see section 12.

### events
Append-only audit log: `id`, `run_id`, `task_key` (nullable), `attempt_id`
(nullable), `worker_id` (nullable), `kind`, `message`, `data` jsonb,
`created_at`. Written **in the same transaction** as the transition it
describes. The dashboard uses it to show recovery evidence (e.g.
`lease_expired` on worker A followed by `task_claimed` by worker B).

## 4. Workflow definitions

```json
{
  "name": "document-processing",
  "version": 1,
  "description": "...",
  "tasks": [
    {"key": "validate", "type": "doc.validate", "depends_on": [],
     "max_attempts": 3, "timeout_seconds": 30,
     "backoff_base_seconds": 1.0, "backoff_max_seconds": 30.0,
     "params": {}, "resource": "gpu0", "group": "model-a"}
  ]
}
```

Validation (rejects with HTTP 422 and a list of errors):
* `name` matches `^[a-z0-9][a-z0-9-]{0,63}$`; `version` integer 1..10000.
* 1..5000 tasks (1.3; was 50); task keys unique and match `^[a-z][a-z0-9_]{0,39}$`.
* `type` must be a **registered task type** (section 9). No shell commands, no
  user-supplied code.
* every `depends_on` entry names an existing task; no self-dependency; no
  duplicate entries.
* the graph is **acyclic** (Kahn's algorithm; the error names a cycle).
* `max_attempts` 1..10, `timeout_seconds` 1..21600 (1.3; was 600), `0 < backoff_base ≤
  backoff_max ≤ 300`; `params` ≤ 4 KiB serialized.
* optional `resource` matches `^[a-z0-9][a-z0-9._-]{0,39}$`; optional `group` is 1..100
  characters (1.3). They are stored in the normalized spec only when set, so a v1.2
  definition normalizes exactly as before.

Definitions are versioned and immutable. Registering an existing
`(name, version)` with an identical spec is a no-op (200); with a different spec
it is a 409.

## 5. State machines

### 5.1 Run states

```
            submit
              │
              ▼
          ┌────────┐  all tasks succeeded         ┌───────────┐
          │running │ ───────────────────────────▶ │ succeeded │ (terminal)
          └────────┘                              └───────────┘
           │   ▲  │ no task pending/queued/running
           │   │  │ and ≥1 task failed            ┌────────┐
           │   │  └─────────────────────────────▶ │ failed │
           │   └─────── manual retry ──────────── └────────┘
           │ cancel requested
           ▼
       ┌──────────┐ no task running               ┌───────────┐
       │cancelling│ ────────────────────────────▶ │ cancelled │ (terminal)
       └──────────┘                               └───────────┘
```

| # | from | to | trigger | guard |
|---|------|----|---------|-------|
| R1 | (none) | running | submit | definition exists, input valid |
| R2 | running | succeeded | task transition | every task `succeeded` |
| R3 | running | failed | task transition | no task in `pending/queued/running`, ≥1 `failed` |
| R4 | running | cancelling | cancel request | — (if no task is running, R5 happens in the same transaction) |
| R5 | cancelling | cancelled | task transition / cancel request | no task `running` |
| R6 | failed | running | manual retry | run is `failed` |

`failed` is terminal unless manually retried. `succeeded` and `cancelled` are
final. Cancel on `cancelling` is an idempotent no-op; cancel on a terminal run is
rejected (409). Retry on anything other than `failed` is rejected (409).

### 5.2 Task states

| # | from | to | trigger | guard / effect |
|---|------|----|---------|----------------|
| T1 | (none) | pending | run created | task has dependencies |
| T2 | (none) | queued | run created | task has no dependencies; input materialized |
| T3 | pending | queued | a dependency succeeded | **all** dependencies `succeeded` and run `running`; input materialized |
| T4 | queued | running | claim | `available_at <= now()`, run `running` and not cancel-requested; new attempt inserted |
| T5 | running | succeeded | completion with valid token | output stored in the same transaction |
| T6 | running | queued | attempt failed / timed out / lease expired, retryable, `failure_count < max_attempts` | `available_at = now() + backoff` |
| T7 | running | failed | attempt failed / timed out / lease expired and (not retryable or `failure_count >= max_attempts`) | descendants → `blocked` (T9) |
| T8 | running | queued | attempt released (graceful shutdown) | not counted as a failure; `available_at = now()` |
| T9 | pending | blocked | an ancestor failed terminally | — |
| T10 | pending/queued | cancelled | cancel request | — |
| T11 | running | cancelled | worker acknowledges cooperative cancel | run is `cancelling` |
| T12 | running | cancelled | attempt failed/expired/timed out/released while run is `cancelling` | no retry is scheduled |
| T13 | failed | queued | manual retry | `failure_count := 0`; dependencies are all succeeded by construction |
| T14 | blocked | pending | manual retry | then T3 if all deps already succeeded |

`succeeded`, `cancelled` are final for a task. `failed` and `blocked` change only
through manual retry. `failure_count` counts `failed`, `timed_out`, and
`lease_expired` attempts. `released` and `cancelled` attempts do not count.
After a counted failure, `failure_count` is incremented **first**; the task is re-queued
iff the error is retryable and the *new* `failure_count < max_attempts`. So
`max_attempts` is the total number of counted attempts a task may make.

### 5.3 Attempt states

`running` → one of `succeeded`, `failed`, `timed_out`, `lease_expired`,
`cancelled`, `released`. All are final (a trigger rejects changing a final attempt). Only an attempt in `running` whose
`lease_token` matches and whose lease has not expired (`lease_expires_at >
now()`) may be heartbeated or reported by its worker. The scheduler may move a
`running` attempt to `lease_expired` (lease lapsed) or `timed_out`
(`now() >= started_at + timeout_seconds + timeout_grace`). When both conditions hold,
lease expiry is checked first, so the attempt is recorded as `lease_expired`; both count
as one failure.

## 6. Execution

### 6.1 Submission and idempotency

`submit_run` validates the input, resolves the workflow version (latest when
omitted), computes `request_hash`, and in one transaction inserts the run with
`INSERT ... ON CONFLICT (idempotency_key) DO NOTHING RETURNING id`. If the key
already exists, it reads the existing run: same `request_hash` → returns that run
with `created = false` (HTTP 200); different hash → `IdempotencyConflict`
(HTTP 409). The unique constraint, not a Python check, guarantees that
concurrent submissions with one key produce one run. All tasks are inserted in
the same transaction as the run (T1/T2). Idempotency keys are global (not per
workflow) and never expire. The hash uses the *resolved* version, so re-using a key
without `workflow_version` after a newer version is registered is a conflict (409); pass
the version explicitly to make retries robust to new versions.

### 6.2 Task input materialization

When a task becomes `queued` its `input` column is written as:

```json
{"run_input": <run.input>, "params": <task params>, "deps": {"<dep key>": <dep output>}}
```

so any worker can execute it using only the database. Task input is bounded
because run input (64 KiB) and outputs (64 KiB each, enforced at completion) are
bounded.

### 6.3 Claim (T4)

One transaction:

```sql
SELECT t.id FROM tasks t JOIN runs r ON r.id = t.run_id
WHERE t.status = 'queued' AND t.available_at <= now()
  AND r.status = 'running' AND r.cancel_requested_at IS NULL
ORDER BY t.available_at, t.created_at
LIMIT 1 FOR UPDATE OF t SKIP LOCKED;
-- insert attempt (attempt_number = attempt_count + 1, new lease_token,
--   lease_expires_at = now() + lease_seconds)
-- update task: status running, current_attempt_id, attempt_count + 1
-- insert event task_claimed
```

`SKIP LOCKED` lets many workers claim concurrently without blocking or
double-claiming; the partial unique index on running attempts is the backstop.

**Resources and groups (1.3).** The claim adds
`AND (t.resource IS NULL OR t.resource = ANY(:worker_resources))` and orders by
`(t.affinity_group IS NOT DISTINCT FROM :last_group) DESC, t.available_at, t.created_at,
t.task_key`, so a worker takes a ready task of the group it ran last (the loaded model)
before anything else. With `group_hold_seconds > 0`, tasks of other groups (and untagged
tasks) are not claimed while a task of the last group that this worker could claim becomes
available within that many seconds (a retry in backoff), so the worker does not switch
models and switch back. `task_key` is the final tie-break because tasks created in one
transaction share `created_at`.

### 6.4 Heartbeat

Every `heartbeat_seconds` the worker's heartbeat thread issues one statement for
all its in-flight attempts:

```sql
UPDATE attempts SET heartbeat_at = now(), lease_expires_at = now() + :lease
WHERE id = :id AND lease_token = :token AND status = 'running'
  AND lease_expires_at > now()
```

returning, per attempt, whether ownership was renewed and whether the run has
`cancel_requested_at` set. **A lapsed lease is never revived**, even if the
scheduler has not yet expired it. The same thread updates `workers.last_heartbeat_at`.

### 6.5 Reporting results

`complete_attempt(attempt_id, lease_token, output)`, `fail_attempt(...)`,
`cancel_attempt(...)`, `release_attempt(...)` each run one transaction:

1. lock the run row (`FOR UPDATE`);
2. guarded update of the attempt: `WHERE id = :id AND lease_token = :token AND
   status = 'running' AND lease_expires_at > now()`. Zero rows → the report is
   **stale**; the function returns `False` and changes nothing;
3. apply the task transition (T5–T8, T11, T12) and its consequences in the same
   transaction: store output (T5); promote ready children (T3); block
   descendants (T9); finalize the run (R2, R3, R5); write events.

Completion stores the output and marks the task succeeded atomically, so a
completed output is never lost and never half-written.

**Completion hook (1.3).** A handler may return `HandlerResult(output, on_complete)`.
`on_complete(conn, run, task, attempt)` runs inside the completion transaction after
ownership is verified and the task is marked succeeded, before children are promoted. A
side record it writes (e.g. a benchmark result) therefore commits together with the
success or not at all. If it raises, nothing is committed; an `IntegrityError` is reported
as a non-retryable failure (a constraint violation is not an outage). Handlers never write
engine state themselves; they may read it through `TaskContext.db`. Output must be a JSON object of
at most 64 KiB; otherwise `complete_attempt` raises `ValidationFailed` without changing
state, and the worker reports a **non-retryable** failure (T7) instead.

`cancel_attempt` on a run that is *not* cancelling (the handler stopped for another
reason) behaves exactly like `release_attempt` (T8).

### 6.6 Recovery (scheduler)

Every `scheduler_interval_seconds` the scheduler:
1. selects up to N attempts that are `running` with `lease_expires_at <= now()`
   (lease lapsed — worker crashed, hung, partitioned, or too slow to
   heartbeat), and for each, in its own transaction, locks run → task →
   attempt, re-checks the condition, marks the attempt `lease_expired`, and
   applies T6/T7/T12 exactly like a failure;
2. does the same for attempts past `started_at + timeout_seconds +
   timeout_grace_seconds` (status `timed_out`) — a backstop for a worker that
   keeps heartbeating but cannot stop a stuck handler;
3. nothing for workers: a worker is *stale* when its heartbeat is older than
   `lease_seconds`, derived at read time. A hard-killed worker's row keeps
   `status = 'active'`; the dashboard shows it as stale and later as history.

Running several schedulers is safe: each transition is guarded by the re-check
under lock.

### 6.7 Retries and backoff

After a counted failure, if the error is retryable and `failure_count <
max_attempts`, the task is re-queued with
`available_at = now() + delay`, where

```
raw   = min(backoff_max, backoff_base * 2 ** (failure_count - 1))
delay = raw/2 + uniform(0, raw/2)          # "equal jitter"
```

so delay ∈ [raw/2, raw]. Handlers raise `PermanentTaskError` for errors that
retrying cannot fix (e.g. an invalid document); those fail the task
immediately (T7). Lease expiry and timeouts are retryable.

### 6.8 Terminal failure propagation

When a task fails terminally (T7) all its transitive descendants that are
`pending` become `blocked` (T9) in the same transaction. Tasks that do not depend
on the failed task keep running to completion (the engine does not fail fast),
so as much successful work as possible is preserved for a manual retry. When no
task is `pending/queued/running`, the run becomes `failed` (R3) and `runs.error`
names the first failed task.

### 6.9 Cancellation (cooperative)

`request_cancel(run_id)`: lock the run; if `running` → set `cancelling` and
`cancel_requested_at`; tasks `pending/queued` → `cancelled` (T10); if no task is
`running` → `cancelled` (R5) immediately. Running tasks learn of the request at
their next heartbeat; the worker sets the handler's cancellation flag; the handler
stops at its next check point and the worker calls `cancel_attempt` (T11).

**Races, defined:**
* *Completion vs cancel:* both lock the run row, so one happens first.
  - Completion first: the task is `succeeded` with its output; cancel then
    cancels remaining tasks.
  - Cancel first: the run is `cancelling`; a valid completion afterwards is
    **still recorded as `succeeded`** (its effects may already have happened;
    discarding the output would hide that), but its children are not promoted
    (they are already `cancelled`). The run becomes `cancelled` once nothing is
    running.
* *Claim vs cancel:* the claim skips runs with `cancel_requested_at` set. A claim
  that committed just before the cancel produces a running task that is then
  cancelled cooperatively.
* *Failure while cancelling:* no retry is scheduled; the task becomes `cancelled` (T12).

Cancellation never reverses effects that already happened (a sent notification
stays sent). A handler that ignores the flag runs until it finishes or times out.

### 6.10 Manual retry

`retry_run(run_id)`: lock the run; reject unless `failed` (409 for running,
cancelling, succeeded, cancelled). Then, in one transaction:
* tasks `succeeded` are untouched (outputs preserved, not re-executed);
* `failed` → `queued` (T13) with `failure_count = 0` — **retry counters reset**
  so each manual retry grants a fresh `max_attempts` budget; `attempt_count`
  keeps increasing so attempt numbers stay unique and history is preserved;
* `blocked` → `pending` (T14), then any pending task whose dependencies all
  succeeded → `queued`;
* re-queued tasks get `available_at = now()`, `finished_at = NULL` and a freshly
  materialized `input` (identical, because dependency outputs never change);
  `last_error` is kept for reference until the next attempt finishes;
* run → `running` (R6), `manual_retry_count += 1`, `finished_at`/`error` cleared;
* there is no limit on the number of manual retries (educational scope);
* event `run_retried`.

### 6.11 Wake-up notifications (1.5)

Every transaction that makes a task `queued` also executes
`pg_notify('relayflow_task_ready', '')`: submission (T2), promotion (T3), a retry after a
failure, timeout or lease expiry (T6, from a worker or the scheduler), a release (T8) and a
manual retry (T13, T14). PostgreSQL delivers a notification only when its transaction
commits, never after a rollback, and merges identical ones within a transaction, so a
listener that is woken can already see the task.

**A notification is only a hint.** It carries no data, and no state depends on it. A worker
that receives one runs the ordinary claim (6.3), which alone decides who gets the task: when
several workers wake for one task, one claims it and the others find nothing. PostgreSQL does
not store notifications for sessions that are not listening, so one can be lost (listener
reconnecting, worker starting). A lost notification can delay a task by at most one
`poll_interval_seconds` while a worker with a free slot is running; it can never lose the task.

**Delayed retries.** The notification for a retry in backoff arrives before the task may be
claimed. When a claim finds nothing, the same transaction therefore also reads how long it is
until the next `queued` task this worker could claim becomes available, and the worker waits
no longer than that. Reading both in one transaction (one `now()`) leaves no gap in which a
task is too late for one query and too early for the other.

Cost: PostgreSQL serializes the commits of transactions that notify, one connection per
worker is used for listening, and one ready task wakes every idle worker.

## 7. Worker

### 7.1 Loop and bounded concurrency
A worker has `concurrency` slots (thread pool). The main loop claims a task only
when a slot is free, so in-flight work per worker is bounded. When nothing is
claimable it waits until the first of: a wake-up notification (6.11), the moment the next
retry it could claim is due, and `poll_interval_seconds`. The last is the fallback that keeps
the engine correct without notifications.

**Listener (1.5).** A separate thread holds one dedicated connection, outside the pool, that
executes `LISTEN` and sets the claim loop's wake flag on each notification. The loop clears
the flag *before* each claim, so a notification that arrives between a failed claim and the
wait ends the wait at once. After every (re)connect the listener sets the flag itself, because
notifications sent while it was not listening are lost. If the connection fails, it reconnects
with capped backoff (0.5 s to 5 s) that is reset only after a connection has stayed up, so
neither an outage nor a connection that keeps dropping causes a busy loop; polling continues
meanwhile. The wait is taken in short slices, so a stop request is noticed promptly even with
a long poll interval.

A worker claims only task types it has a handler for (`task_type = ANY(:types)` added
to the claim in 6.3). With the default configuration every worker has every built-in
handler, so this changes nothing; it matters only for declared types (section 9.2).

**Exclusive resources (1.3).** `RELAYFLOW_WORKER_RESOURCES` names resources the worker
holds, e.g. `gpu0` or `scoring`. At startup the worker takes a PostgreSQL session-level
advisory lock per resource (`pg_try_advisory_lock(hashtextextended('relayflow-resource:'
|| name, 0))`) on a dedicated connection that is **detached from the pool**, so closing it
really ends the session. If any resource is already held the worker refuses to start
(exit 3): two workers can never share a GPU. A killed worker's connection closes and
PostgreSQL releases its locks. The heartbeat thread checks the lock connection; if it is
lost (database restart) the worker stops claiming resource-tagged tasks until it holds the
locks again. The worker's `concurrency` is therefore the limit of jobs at once on that
resource. The worker remembers the group of the task it claimed last and passes it to the
claim (6.3).

### 7.2 Timeouts
Handlers receive a `TaskContext` with `deadline`, `cancelled()` and
`check()` (raises `TaskCancelled`/`TaskTimedOut`). Python cannot safely kill a
thread, so timeouts are **cooperative**: at the deadline the worker sets the
context's timeout flag, reports `timed_out` via `fail_attempt(kind="timed_out")`,
and stops renewing that lease. The thread's slot stays occupied until the thread
actually returns, so a stuck handler reduces capacity but never exceeds the
bound. The scheduler's timeout check (6.6) is the backstop.

### 7.3 Database outages and lost ownership
If heartbeats fail (database unreachable), the worker keeps a local fail-safe
deadline per attempt: `last successful renewal (monotonic clock) + lease_seconds
- safety_margin`. Past that deadline the worker assumes it has lost ownership:
it sets the handler's cancellation flag and discards the eventual result (a
report would be rejected anyway, since the lease is expired in PostgreSQL time).
It stops claiming new work until the database is reachable again (retrying with
capped backoff). Reports that fail because the database is down are retried
until the local deadline passes; after that they are abandoned and the
scheduler re-queues the task.

Heartbeats run on a Python thread. A handler that holds the GIL for a long time in C
code, a long GC pause, or a very slow database can delay heartbeats past the lease; the
task is then re-executed while the first execution may still be running. This is
another source of at-least-once duplicates, alongside crashes. Keep
`lease_seconds ≥ 3 × heartbeat_seconds` (defaults 10 s / 3 s); the code enforces only
`heartbeat_seconds < lease_seconds / 2`.

**Engine-state protection is not external-effect protection.** Tokens stop a
stale worker from changing RelayFlow's tables. They cannot stop a stale process
that is still running from calling an external service. That is why the notify
task sends an idempotency key (section 9) and why the guarantee is
at-least-once.

### 7.4 Graceful shutdown
Task modules may register shutdown hooks (`register_shutdown_hook`); a gracefully stopping
worker runs them after its in-flight work is released (1.3), e.g. to stop a model server.

On SIGTERM/SIGINT: stop claiming; keep heartbeating while in-flight tasks finish,
up to `shutdown_grace_seconds`; then set cancellation flags and release
(`release_attempt`, T8) any attempt still owned, so it is re-queued immediately
instead of waiting for lease expiry; mark the worker `stopped`. In Docker,
`docker compose stop` sends SIGTERM. On Windows another process cannot deliver
SIGTERM (`Popen.terminate()` is a hard kill); graceful stop there means
`CTRL_BREAK_EVENT` (handled as SIGBREAK) to a worker started in its own process group,
or Ctrl+C in its console.

## 8. Guarantees and non-guarantees

* **At-least-once execution.** A task handler may run more than once (crash
  after effect, before acknowledgement; lease expiry of a slow worker).
  RelayFlow does **not** provide exactly-once execution.
* At most one attempt per task is `running` in the database at any instant
  (partial unique index).
* A task is dispatched only after all its dependencies succeeded.
* A stale attempt (expired or superseded token) cannot heartbeat or change task,
  run, or output state.
* A succeeded task's output is never overwritten, including across manual
  retries.
* Duplicate external effects are prevented **only** where the receiving service
  implements idempotency (the mock notification service does).
* Benchmark results (section 12): at most one stored result per (run, model, item), enforced
  by the primary key, written in the same transaction as the step's success. A generation
  may still *execute* more than once (at-least-once); only one execution's result is
  stored.
* A `cancelled` run may contain `succeeded` tasks: work that finished before (or
  racing with) the cancel keeps its result. Cancellation never undoes effects.
* Python has no equivalent of Go's race detector. Concurrency is verified with
  multi-threaded and multi-process tests, deterministic lock interleavings, and SQL
  invariant checks after every scenario (`relayflow.testing.check_invariants`).

## 9. Task types and the demonstration workflow

Registered types (the only executable code):

| type | does |
|---|---|
| `doc.validate` | checks `title` (1..200 chars) and `text` (1..20 000 chars, printable); permanent error if invalid |
| `doc.word_count` | words, unique words, lines, characters, average word length |
| `doc.keywords` | top-N (param `top_n`, default 8) non-stopword terms by frequency, ties broken alphabetically |
| `doc.report` | combines the above into a report dict with a deterministic SHA-256 digest |
| `notify.report_ready` | POSTs to the mock notification service with `Idempotency-Key: relayflow:<run_id>:<task_key>` (stable across attempts) |
| `demo.sleep` | sleeps `run_input.seconds` if present, else `params.seconds`, else 0 (≤ 60), cooperatively; for tests/benchmarks |
| `demo.noop` | returns immediately; for dispatch benchmarks |
| `demo.fail` | always raises a retryable error; for tests |
| `bench.generate` | one (model, item) generation; stores the raw output in `bench_results` (section 12) |
| `bench.score` | scores every stored result of the run; writes `bench_scores` (section 12) |

`document-processing` v1: `validate` → (`word_count`, `keywords`) → `report` →
`notify`. Run input: `{"title": str, "text": str, "demo": {...}?}`.

`demo` options (bounded, all optional):
* `delay_seconds: {task_key: 0..30}` — cooperative extra delay; always allowed.
* `fail_attempts: {task_key: [attempt numbers]}` — the handler raises a retryable
  error on those attempts. **Fault injection**: requires
  `RELAYFLOW_ENABLE_FAULT_INJECTION=1` on both API (else 422) and worker (else
  ignored).
* `crash_after_execute: {task_key: [attempt numbers]}` — the worker process
  calls `os._exit(137)` after the handler returns, before reporting. Fault
  injection, same gating.

### 9.1 Mock notification service
Separate process with its own PostgreSQL server (`mocknotify-db` in Docker Compose), so
an outage of RelayFlow's database does not affect it. `POST /notifications` with header
`Idempotency-Key` and JSON body. In one transaction it does
`INSERT ... ON CONFLICT (idempotency_key) DO NOTHING`; if the key exists and the
body hash matches, it returns the **existing** record (200, `"duplicate": true`);
if the hash differs, 409. `GET /notifications` lists records with their
`delivery_count` (incremented on duplicates) for verification.

### 9.2 Externally implemented task types (opt-in)
Two settings let an operator add a task type whose code lives outside this repository
(first use: real benchmark backends and scorers, section 12):

* `RELAYFLOW_TASK_MODULES` — comma-separated modules imported by the registry at
  startup; importing a module registers its handlers with `@task_type`. A module that
  cannot be imported is a startup error. It is set only on the specialised worker, in
  an environment where that code is installed.
* `RELAYFLOW_WORKER_TASK_TYPES` — optional; restricts what one worker claims to a subset
  of the types it can execute (a startup error if it names a type without a handler).
  Lets a specialised worker take only its own tasks.
* `RELAYFLOW_DECLARED_TASK_TYPES` — comma-separated type names that definitions may use
  although this process has no handler for them. Set on the API (which never executes
  tasks and so needs only the name).

Workers claim only executable types (7.1), so a declared task waits in `queued` until a
worker with the handler is running; no other worker claims and fails it. Only operator
configuration selects code: requests still cannot submit code or commands.

## 10. HTTP API (prefix `/api`)

| method | path | success | errors |
|---|---|---|---|
| GET | `/health` | 200 `{status, database}` | 503 if DB unreachable |
| GET | `/workflows` | 200 list | |
| POST | `/workflows` | 201 created / 200 identical exists | 409 different spec, 422 invalid |
| GET | `/workflows/{name}/versions/{version}` | 200 | 404 |
| POST | `/runs` body `{workflow_name, workflow_version?, input, idempotency_key?}` (or header `Idempotency-Key`) | 201 new / 200 existing | 404 workflow, 409 key conflict, 413/422 invalid |
| GET | `/runs?status=&limit=&offset=` | 200 `{items, total}` | 422 bad status |
| GET | `/runs/{id}` | 200 run + tasks (+ attempts) | 404 |
| GET | `/runs/{id}/events` | 200 list | 404 |
| POST | `/runs/{id}/cancel` | 202 | 404, 409 terminal |
| POST | `/runs/{id}/retry` | 200 | 404, 409 not failed |
| GET | `/workers` | 200 list with `healthy` flag | |
| GET | `/overview` | 200 counts by run status, task status, workers | |
| GET | `/bench/runs?limit=` (1.3) | 200 list of benchmark runs with generation-step counts | |
| GET | `/bench/runs/{id}` (1.3) | 200 progress per model and per resource (12) | 404 not a benchmark run |
| POST | `/bench/runs` body `{question_set, models?}` (1.3) | 201 new / 200 existing `{run_id, created, benchmark, models}` | 422 unknown set or model, invalid spec, or disabled; 409 spec changed (12) |

Error body: `{"detail": {"code": "...", "message": "..."}}`.

## 11. Configuration (environment)

| variable | default | meaning |
|---|---|---|
| `RELAYFLOW_DATABASE_URL` | `postgresql+psycopg://relayflow:relayflow@127.0.0.1:5433/relayflow` | |
| `RELAYFLOW_LEASE_SECONDS` | 10 | lease length |
| `RELAYFLOW_HEARTBEAT_SECONDS` | 3 | must be < lease/2 |
| `RELAYFLOW_POLL_INTERVAL_SECONDS` | 0.5 | idle claim polling; the fallback when a notification is lost (6.11) |
| `RELAYFLOW_WORKER_CONCURRENCY` | 4 | slots per worker |
| `RELAYFLOW_SCHEDULER_INTERVAL_SECONDS` | 1.0 | recovery loop |
| `RELAYFLOW_TIMEOUT_GRACE_SECONDS` | 5 | scheduler timeout backstop grace |
| `RELAYFLOW_SHUTDOWN_GRACE_SECONDS` | 10 | |
| `RELAYFLOW_NOTIFY_URL` | `http://127.0.0.1:8100` | mock service |
| `RELAYFLOW_ENABLE_FAULT_INJECTION` | `0` | test/demo only |
| `RELAYFLOW_WORKER_NAME` | `worker` | prefix for worker id |
| `RELAYFLOW_TASK_MODULES` | empty | extra handler modules to import (9.2) |
| `RELAYFLOW_DECLARED_TASK_TYPES` | empty | type names accepted without a local handler (9.2) |
| `RELAYFLOW_WORKER_TASK_TYPES` | empty | restrict this worker's claims to these types (9.2) |
| `RELAYFLOW_WORKER_RESOURCES` | empty | resources held exclusively by this worker, e.g. `gpu0` (7.1) |
| `RELAYFLOW_WORKER_GROUP_HOLD_SECONDS` | 0 | stay on the last group while its retry is due within this time (6.3) |
| `RELAYFLOW_BENCH_DATA_DIR` | empty | benchmark data files (items, keys) on this host (12) |
| `RELAYFLOW_BENCH_FAKE_DIR` | temp dir | state of fake model servers (12, tests only) |
| `RELAYFLOW_BENCH_SPEC_DIR` | empty | benchmark specs `POST /bench/runs` may start (12); empty = disabled |
| `RELAYFLOW_API_URL` | `http://127.0.0.1:8000` | where the MCP server reaches the API (12) |
| `RELAYFLOW_RESEARCH_PYTHON` | empty | the research project's own interpreter, for the `research` backend and scorer (12, 1.4) |
| `RELAYFLOW_RESEARCH_CODE_DIR` | empty | directory of the research harness's runner modules, called where they live (12, 1.4) |
| `RELAYFLOW_RESEARCH_WORK_DIR` | empty | server logs, GPU telemetry and judge outputs of `research` runs; outside the repository (12, 1.4) |

## 12. Benchmark runs (1.3)

**Shape.** A benchmark spec (`benchmarks/fake/fake-10.json` is the local example) names an
items file and its SHA-256, the models (each pinned to a resource such as `gpu0`), the
backend that serves them, the scorer and the retry policy. `python -m relayflow.bench submit
SPEC` registers the workflow `bench-<name>` v1 and starts one run with the idempotency key
`bench:<name>` (submitting again returns the same run):

* one `bench.generate` task per (model, item), key `gNN_PPPPP` (model index, position in
  that model's deterministically shuffled item order), `resource` = the model's resource,
  `group` = the model;
* one `score` task (`bench.score`, resource `scoring` by default) that depends on every
  generation task.

**Data stays out of the engine's inputs and out of git.** Item texts are read by each
worker from `RELAYFLOW_BENCH_DATA_DIR` and verified by SHA-256; run inputs and task params
carry only file names, hashes and item ids. `scripts/check_no_benchmark_data.py` (git
hooks in `.githooks/`, and CI) blocks questions, answer keys and model outputs from commits.

**Generation step.** The worker's `ModelHost` for the task's resource loads the model once
and shares it among the worker's slots; switching models waits until no slot uses the
current one. The backend returns a raw record (`final_text`, optional `reasoning_text`,
token counts, timings). The result is inserted into `bench_results` by the completion hook
(6.5): primary key `(run_id, model, item_id)` — the result idempotency key — plus unique
`task_id` and `attempt_id`, an immutability trigger, and `content_sha256` (hash of the
reasoning and final text) for comparing runs. A model-loaded event records each load.
Errors: `BackendBroken`/`ModelOutOfMemory` and other exceptions are retryable (the model is
reloaded before the next use); timeouts are retryable (6.7); a step that fails
`max_attempts` times fails alone (6.8) and the other steps continue.

**Score step.** Runs on the worker holding `scoring` (the locked scoring environment, the
only place with the answer key). It reads all stored results of the run, checks there is
exactly one per generation step, calls the scorer, and inserts one `bench_scores` row per
(run, model, item) in its completion hook. Scorers may return `PENDING_SCORING` (no
verdict) for items they cannot score yet. Because the score step depends on every
generation step, a run with a failed generation step ends `failed` with scoring
`blocked`; a manual retry (6.10) re-runs only the failed steps, then scoring.

**Backends and scorers.** Built in: `fake` backend (`relayflow.bench.fake_model`: a separate
HTTP server process per loaded model, with load time, a per-resource memory budget that
makes an un-reaped orphan cause "out of memory", and deterministic answers) and `fake`
scorer (an optional `seconds` delay lets crash tests kill the scoring worker mid-score).
Others register from a module in `RELAYFLOW_TASK_MODULES` with
`@backend("name")` / `@scorer("name")`. A scorer is called as `scorer(results, options, ctx)`
with the score step's task context (1.4).

**Research backend and scorer** (1.4, `relayflow.bench.research`, opt-in through
`RELAYFLOW_TASK_MODULES`). They run the research harness on the GPU host without copying it:
each backend instance (and each score step) starts `relayflow/bench/research_bridge.py`, a
standard-library-only script, under `RELAYFLOW_RESEARCH_PYTHON`. The bridge imports the
harness modules from `RELAYFLOW_RESEARCH_CODE_DIR` and calls them unchanged over a JSON-lines
pipe, in its own process group:

* *load*: refuses if `nvidia-smi` fails (no telemetry) or another process uses the GPU, checks
  the GGUF's size (and, with `verify_gguf`, its SHA-256) against the harness's model registry,
  then starts the model's llama-server through the harness's server manager (frozen arguments,
  chat template, port from the backend option `port`). The `model_loaded` event records the
  hashes of the harness's subset, item file, registry and template, the llama-server version,
  and the server's offload report. Backend option `expected` (hashes) makes a load refuse
  changed frozen files (permanent error).
* *generate*: the harness's own per-item function (its seed rule, budgets, loop detector and
  up-to-3-attempt infrastructure retry); its record is the stored raw result. RelayFlow's
  per-item seed is not used. A record whose harness status is an infrastructure failure is
  stored like any other answer and scored as the harness scores it (incorrect), as in the
  research protocol. Only a dead bridge, an error reply or a refused load raises
  (`BackendBroken`, retryable), and RelayFlow retries the step after reloading.
* *score*: the harness's judges (on the GPU) for exactly the run's answers, then its scoring
  function; each `bench_scores` row keeps the harness's status and row as `detail`. The judges
  need the GPU, so the score step must run in the worker that holds the scorer option
  `gpu_resource` (default `gpu0`), e.g. one worker with `RELAYFLOW_WORKER_RESOURCES=gpu0,scoring`;
  the scorer then unloads that resource's model and keeps it free (`ModelHost.exclusive`: no
  slot may load or use a model until it returns).

Cancellation, a timeout or a lost lease kills the bridge's process group (bridge and
llama-server). **Orphan cleanup after a hard-killed worker** (1.5): when the bridge's stdin
closes without an exit request it kills everything it started and itself, even in the middle
of a question. If the bridge was killed too, the next bridge of the same deployment (same
`RELAYFLOW_RESEARCH_WORK_DIR`) stops what is left before it loads and records it as
`orphans_reaped`. Processes are identified in `/proc` by an environment variable that names the
worker (pid and start time) and is inherited by everything the bridge starts, never by
program name. The cleanup waits up to 30 s for the processes to be gone; one that is still
alive then is logged, not recorded as reaped, and tried again by the next bridge. The cleanup does
not check that GPU memory is free. If the GPU still counts as busy, the load or the judging is refused and
that attempt fails (retryable, within `max_attempts`). Each attempt of the score step writes its judge files to its own directory, so
a half-written file of a killed attempt is not read. The items file of a research run holds item ids and benchmark names only
(`prompt` omitted): questions, answer keys and outputs stay on the host (the harness's files,
`bench_results`, `RELAYFLOW_RESEARCH_WORK_DIR`).

**Starting through the API** (1.3, added 2026-11-27). `POST /api/bench/runs` with
`{question_set, models?}` starts the run for the spec `<RELAYFLOW_BENCH_SPEC_DIR>/<question_set>.json`
(the items file must be in `RELAYFLOW_BENCH_DATA_DIR` on the API host; both unset = disabled,
422). `models` omitted, empty or naming every model = the spec unchanged (same run as
`python -m relayflow.bench submit`). A strict subset keeps the spec's model order and is named
`<name>-<first 8 hex of sha256 of the chosen keys joined by ",">`, so each choice of models
has its own definition and idempotency key; the same choice again returns the same run
(200, `created: false`). Unknown question sets or models: 422 listing what is available.
Like every API call this only records the run; workers holding the resources execute it.

**MCP server** (`python -m relayflow.bench.mcp_server`, stdio, official MCP Python SDK).
A stateless client of this HTTP API at `RELAYFLOW_API_URL`; no database connection. Tools:
`start_run(question_set, models?)` → `POST /bench/runs`; `run_status(run_id)` →
`GET /bench/runs/{id}`; `list_runs(limit=20)` → `GET /bench/runs`; `cancel_run(run_id)` →
`GET /bench/runs/{id}` (refuses runs that are not benchmark runs, 404, and finished runs),
`POST /runs/{id}/cancel` (6.9), then `GET /bench/runs/{id}` to report what was kept. Cancel
keeps every stored result (immutable rows); a running step either stops at its check point
without storing or completes and stores its one result (the primary key forbids a second).
A cancelled run is final and cannot be resumed; starting the same question set and models
again returns the cancelled run. API errors are returned as MCP tool errors with the
API's message.

**Fault injection** (`faults` in the spec: `oom`, `hang`, `error` per item and attempt)
requires `RELAYFLOW_ENABLE_FAULT_INJECTION=1` on the submitter and the worker.

**Progress** (`GET /api/bench/runs/{id}`, `python -m relayflow.bench status`, the
dashboard's Benchmarks page). Read-only, from persisted state only:

* per model: generation steps done (succeeded), failed, running and remaining (not yet
  succeeded, failed or cancelled), results and scores stored, and the mean measured
  `wall_seconds` of its stored results;
* per resource the run uses (the *GPU assignment*): the healthy worker (section 3)
  listing it in `workers.resources` (a worker registers its resources only after taking
  their advisory locks, so this is the holder), its slot count, the latest
  `model_loaded` event of this run on that resource, and the steps running there;
* time left per resource = Σ over its models (remaining × mean measured seconds per item)
  ÷ the holding worker's slots. It is `null`, with the reason, while a model with work
  left has no stored result yet or no healthy worker holds the resource. It assumes the
  remaining items take as long as the measured ones, counts running steps as not started,
  and excludes model loads not yet seen, retries and the score step. An item's
  `wall_seconds` includes a model load it triggered, so the estimate runs high while a
  model has few results (measured once on the fake model, 2026-11-20: 60.3 s shown at
  one result vs 29.6 s actual). The run's estimate
  is the maximum over its resources (resources run in parallel), `null` if any is `null`.

## Changelog
* 1.0 (2026-10-01) — initial agreed specification.
* 1.1 (2026-10-01) — after the independent review (`docs/spec-review.md`): row locks
  are `FOR NO KEY UPDATE` (fixes claim/cancel deadlock D1); retry-count semantics,
  oversized output, cancel-when-not-cancelling, expiry-vs-timeout precedence, worker
  staleness, idempotency-key scope, retry column resets, GIL/heartbeat risk, timing
  guidance, Windows graceful stop, and succeeded-tasks-in-cancelled-runs made explicit.
* 1.2 (2026-10-01) — the mock notification service gets its own PostgreSQL server in
  Compose (it previously shared RelayFlow's server, so a RelayFlow database outage also
  took the "external" receiver down). No engine behaviour changed.
* 1.3 (2026-11-18; feature freeze lifted by the user for benchmark runs) —
  - opt-in externally implemented task types (9.2, first drafted 2026-10-01): handler
    modules from `RELAYFLOW_TASK_MODULES`, names accepted via
    `RELAYFLOW_DECLARED_TASK_TYPES`, workers claim only types they can execute (7.1),
    optionally narrowed with `RELAYFLOW_WORKER_TASK_TYPES`;
  - task `resource` and `group`; exclusive worker resources held by advisory locks;
    claims prefer the last group, with an optional hold (3, 4, 6.3, 7.1);
  - completion hooks: a handler's side record commits with its success (6.5);
  - limits raised: 5000 tasks per definition (was 50), timeout up to 21600 s (was 600);
  - shutdown hooks (7.4); benchmark runs and their tables (12);
  - benchmark progress endpoints and estimate (10, 12; added 2026-11-20).
  - `POST /bench/runs` and the MCP server (10, 11, 12; added 2026-11-27).
  Defaults leave the behaviour of existing workflows unchanged.
* 1.4 (2026-12-09) — research backend and scorer (12, 11): the bridge to the research harness,
  `RELAYFLOW_RESEARCH_*` settings; scorers receive the task context; an items file's `prompt`
  is optional; `ModelHost.exclusive`. Existing specs and the fake backend are unchanged.
* 1.5 (2026-12-23) — workers are woken by PostgreSQL `LISTEN/NOTIFY` (6.11, 7.1); polling stays
  as the fallback and its default interval is unchanged. Workers also wake when the next
  retry is due instead of at the next poll. Research backend: orphan cleanup after a
  hard-killed worker (12).
