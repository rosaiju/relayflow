# RelayFlow

RelayFlow is a small durable workflow engine written in Python. It runs workflows
(directed acyclic graphs of tasks), saves every step in PostgreSQL, and recovers
unfinished work when a worker process crashes. A React dashboard shows the state
stored in the database: task graphs, attempts, leases, retries and recoveries.

In plain words: you describe a job as a set of steps, RelayFlow writes each step down
in the database before and after it runs, and if a process dies halfway, another
process picks up the unfinished steps. Finished steps are never thrown away.

It also runs **LLM benchmarks** durably: every (model, question) pair is its own
step, each answer is saved once, and a crash costs only the answers that were being
generated at that moment ([Benchmark runner](#benchmark-runner)). An AI agent can
start and watch benchmark runs through a small [MCP server](#mcp-server-let-an-ai-agent-control-benchmark-runs).

It is an educational portfolio project, **not production software**. There is no
authentication, it is meant for local use only, and execution is
**at-least-once**, not exactly-once.

![Run page after a worker crash: the keywords task's lease expired on worker-a and worker-b took over](docs/images/run-recovered.png)

## What it does

- **Versioned workflow definitions.** A definition is a DAG of *registered* task types,
  validated on registration: cycles, missing dependencies and unsupported types are
  rejected. Arbitrary code or shell commands are never accepted. Each run keeps an
  immutable snapshot of its definition.
- **Multiple independent worker processes.** Workers claim tasks atomically with
  `SELECT … FOR NO KEY UPDATE SKIP LOCKED` and hold **leases** that they renew with
  heartbeats. Each attempt has a unique ownership token. Lease decisions use
  PostgreSQL's clock.
- **Recovery.** A separate scheduler process expires lapsed leases and re-queues the
  task, so another worker continues. A stale worker's late heartbeat or completion is
  rejected.
- **Retries and limits.** Retries are bounded, with exponential backoff and jitter.
  Timeouts are cooperative, with a scheduler backstop. Each worker has a fixed number
  of slots (bounded concurrency), and shutdown is graceful.
- **Run control.** Cooperative cancellation, with defined races. Manual retry of
  failed runs keeps successful outputs and the full attempt history.
- **Idempotent submission.** The same key and payload return the same run; a
  different payload under the same key returns 409. A unique constraint enforces this.
- **Database-enforced invariants.** Constraints, a partial unique index (at most one
  running attempt per task) and immutability triggers enforce the rules, not only
  Python checks.
- **A demonstration workflow.** Validate a synthetic document → word count ∥
  keywords → report → notify a separate **mock notification service** that
  deduplicates by a stable `run_id:task_key` idempotency key.

## Benchmark runner

A benchmark asks several models the same questions and scores the answers. Run as one
long script, a crash or reboot halfway means working out what finished and starting
again. RelayFlow turns it into a workflow instead (spec:
[docs/architecture.md section 12](docs/architecture.md#12-benchmark-runs-13)).

- **One task per (model, question) pair.** A benchmark spec (a JSON file, for example
  [benchmarks/fake/fake-10.json](benchmarks/fake/fake-10.json)) names the questions
  file, the models and the scorer. Submitting it creates one generation task for every
  model-question pair, plus one scoring task that waits for all of them. Each
  model's questions run in a fixed, shuffled order.
- **Each result is saved once.** When a generation task finishes, its answer is
  written to `bench_results` in the same transaction that marks the task succeeded.
  The table's primary key is (run, model, question), so PostgreSQL itself refuses a
  second answer for the same pair, and a trigger makes saved rows unchangeable.
  Execution is at-least-once: a task killed mid-answer runs again, but only one
  answer is ever kept.
- **GPU-aware workers.** Each model is pinned to a resource such as `gpu0`. A worker
  that holds `gpu0` takes a PostgreSQL lock on it, so no second worker can use the
  same GPU, and only that worker claims `gpu0`'s tasks. It loads a model once, keeps
  it loaded while it answers that model's questions, and switches models only when
  no slot still uses the current one. Scoring runs on a separate `scoring` worker,
  the only place with the answer key.
- **Retries.** A failed or timed-out task (an error, out of GPU memory, a hang) is
  retried with backoff, up to `max_attempts` (3 by default); the model is reloaded
  first. A lost worker counts as a failed attempt. A task that runs out of attempts
  fails on its own while the others carry on; the scoring step then stays blocked
  and the run ends `failed`, and a manual retry re-runs only the failed tasks and
  the scoring.
- **Progress.** The dashboard's Benchmarks page, `python -m relayflow.bench status
  RUN_ID` and `GET /api/bench/runs/{id}` show, per model, done / failed / running /
  remaining, which worker holds each GPU and which model it last loaded, and the
  time left. Time left is computed only from measured answer times; until a model
  has a finished answer it says "unknown" and why.
- **Benchmark data stays out of git.** Workers read questions and answer keys from a
  local directory (`RELAYFLOW_BENCH_DATA_DIR`) and check their SHA-256; the database
  stores only file names, hashes and question ids. A git hook and CI block
  questions, answer keys and model outputs from commits. Only the synthetic
  `benchmarks/fake/` fixtures are in the repository.

The built-in backend for local tests is a **fake model**: a separate server process per
loaded model that imitates load time, per-question time, GPU memory and deterministic
answers. It is not a GPU and not llama.cpp.

For real models there is the **research backend and scorer** (`relayflow.bench.research`,
spec 12, 1.4). It runs an existing research harness (llama.cpp servers, its frozen
prompts, settings, scorers and LLM judges) from where it lives on the GPU host, in that
project's own Python, through a small bridge process. RelayFlow never copies or imports
the research code; it adds the durable parts: one task per question, each answer stored
once, retries when a process dies, and progress. Configure it on the worker with
`RELAYFLOW_TASK_MODULES=relayflow.bench.research` and `RELAYFLOW_RESEARCH_PYTHON`,
`RELAYFLOW_RESEARCH_CODE_DIR`, `RELAYFLOW_RESEARCH_WORK_DIR`; questions are chosen with
`scripts/research_items.py` (ids only). One real model has been run so far: see
[Real model run](#real-model-run) and the crash test after it, and [STATUS.md](STATUS.md).

### Real model run

The first real-model run was a small check. On 2026-12-09 RelayFlow ran the open-weight
model Ornith-1.5-35B-A3B with llama.cpp on one GPU, through the research backend, on 30
questions from the research project's benchmark panel. The research project's frozen settings
were used unchanged. The research project's own runner had answered and scored the same 30
questions before, so the two runs can be compared:

| | research run | RelayFlow run |
|---|---|---|
| correct answers | 20/30 | 20/30 |
| answers identical to the research run, character for character | | 30/30 |
| mean seconds per question | 66.7 | 66.8 |
| retries | 0 | 0 |
| failures | 0 | 0 |

In plain words: running the benchmark as a durable workflow did not change the results. It
gave the same answers in about the same time.

Limits:
- It was a small check: one model, 30 questions, one run.
- Nothing crashed during it. Crashes with this model were tested later (next section).
- Some of Ornith's answers are graded by LLM judges. gpt-oss-20b was one of these judges: it
  graded answers and was not itself a model being benchmarked. As a judge it gave the same
  verdicts as in the research run on 9/9 answers, but its reasoning text differed on 8/9. That
  text also changes between two uninterrupted RelayFlow runs; why is unknown.
- The settings that differed from the research run, and what is still untested, are in
  [STATUS.md](STATUS.md).

### Crash test results (real model)

On 2026-12-23 the same 30 questions ran again on the same GPU: once without interruption (the
baseline), then three times while `scripts/crash_test_research.py` hard-killed the worker, its
bridge and llama-server, or the scheduler, including once per trial while the answers were being
scored. PostgreSQL was never stopped.

| | baseline | seed 1 | seed 2 | seed 3 |
|---|---|---|---|---|
| run status | succeeded | succeeded | succeeded | succeeded |
| crashes injected | 0 | 6 | 6 | 6 |
| kill_worker | - | 2 | 2 | 2 |
| kill_worker_and_bridge | - | 1 | 1 | 1 |
| kill_worker_tree | - | 1 | 1 | 1 |
| kill_scheduler | - | 1 | 1 | 1 |
| kill_scoring | - | 1 | 1 | 1 |
| stored results / distinct / expected | 30 / 30 / 30 | 30 / 30 / 30 | 30 / 30 / 30 | 30 / 30 / 30 |
| duplicate results | 0 | 0 | 0 | 0 |
| missing results | 0 | 0 | 0 | 0 |
| answers identical to the baseline | reference | 30/30 | 30/30 | 30/30 |
| scores identical to the baseline | reference | 30/30 | 30/30 | 30/30 |
| attempts lost to crashes | 0 | 5 | 5 | 5 |
| steps redone (questions + scoring) | 0 | 4 + 1 | 4 + 1 | 4 + 1 |
| GPU-worker seconds lost in those attempts | 0 | 453.4 | 491.1 | 447.4 |
| other failed attempts | 0 | 0 | 0 | 0 |
| model loads | 1 | 5 | 5 | 5 |
| seconds per model load | 52.4 | 53.5, 54.1, 53.5, 53.5, 53.3 | 53.7, 52.4, 52.4, 53.6, 53.4 | 53.5, 53.6, 53.6, 54.0, 52.3 |
| orphans stopped by the next load | 0 | 1 | 1 | 1 |
| manual retries | 0 | 0 | 0 | 0 |
| total time (s) | 2165.1 | 2800.3 | 2841.9 | 2800.6 |
| time added vs baseline (s) | - | 635.2 | 676.8 | 635.5 |
| processes left running | 0 | 0 | 0 | 0 |
| GPU memory before / after (MiB, RTX 4500 Ada) | 14 / 14 | 14 / 14 | 14 / 14 | 14 / 14 |
| invariant violations | 0 | 0 | 0 | 0 |

In plain words: after 18 crashes no answer was lost, stored twice or changed, and every score was
the same. Each trial redid 4 questions and the scoring, and took 635 to 677 s longer than the
baseline's 2165 s. No manual retry was needed.

One thing did differ: the reasoning text of the judge gpt-oss-20b. It also differs between
uninterrupted runs, and its verdicts never changed. That, the crash log and the limits (one model,
no reboot, no crash during a model load) are in
[benchmarks/crash_results.md](benchmarks/crash_results.md), part B.

### Crash test results (fake model, not a real one)

`scripts/crash_test.py` runs the fake benchmark once without interruption (the
baseline), then three trials (seeds 1, 2, 3) that hard-kill processes at random
moments: the GPU worker, the scoring worker, the scheduler, or everything at once
including PostgreSQL (a simulated reboot). The table below is copied unchanged from
[benchmarks/crash_results.md](benchmarks/crash_results.md), measured 2026-11-19 (UTC)
on Windows 11 with PostgreSQL 17. **Every trial used the fake model** (2 fake models x
10 synthetic questions, real processes). The real-model results are in the section above.

| | baseline | seed 1 | seed 2 | seed 3 |
|---|---|---|---|---|
| run status | succeeded | succeeded | succeeded | succeeded |
| crashes injected | 0 | 7 | 7 | 7 |
| by kind | 0 | 3 kill_gpu_worker, 2 kill_scoring_worker, 2 reboot | 2 kill_gpu_worker, 1 kill_scheduler, 1 kill_scoring_worker, 3 reboot | 2 kill_gpu_worker, 2 kill_scheduler, 1 kill_scoring_worker, 2 reboot |
| stored results / distinct (model, item) | 20 / 20 | 20 / 20 | 20 / 20 | 20 / 20 |
| scores | 20 | 20 | 20 | 20 |
| results identical to baseline (sha256) | reference | 20/20 | 20/20 | 20/20 |
| scores identical to baseline | reference | 20/20 | 20/20 | 20/20 |
| attempts in total | 21 | 32 | 31 | 30 |
| attempts lost to crashes (lease expired) | 0 | 11 | 10 | 9 |
| steps redone (distinct) | 0 | 8 | 5 | 9 |
| attempt-seconds lost | 0 | 30.5 | 30.1 | 17.0 |
| other failed attempts | 0 | 0 | 0 | 0 |
| steps failed, then manual run retry | 0 | 0 | 1 | 0 |
| model loads (seconds) | 2 (7.18) | 7 (27.57) | 6 (25.24) | 5 (19.3) |
| orphan model servers reaped | 0 | 3 | 2 | 2 |
| model servers left running at the end | 0 | 0 | 0 | 0 |
| invariant violations | 0 | 0 | 0 | 0 |
| wall time (s) | 46.9 | 114.0 | 123.3 | 95.2 |
| time added vs baseline (s) | - | 67.1 | 76.4 | 48.3 |
| all checks | pass | pass | pass | pass |

Over the 21 crashes, the record states that 1062.6 generation-seconds of finished
steps were kept instead of being redone (computed from each stored step's measured
time, not by running a restart-from-scratch runner), and 77.6 attempt-seconds of
in-flight work were lost, plus 50.6 s of extra model loading compared with the
baseline. These are seconds of the fake model on a laptop, not GPU-hours.

In seed 2 one step was hit by enough crashes to use up its 3 attempts: a lost worker
counts as an attempt. The run ended `failed`, the harness retried it (only that step
and scoring re-ran), and the final results still matched the baseline. The record's
limitations still apply: these times say nothing about a GPU, and a process kill is not a
power cut.

## Architecture

```
 browser ──▶ dashboard (nginx + React) ──/api──▶ api (FastAPI)  ─┐
                                                                 │ short SQL transactions
 worker-a ─┐                                                     ▼
 worker-b ─┼──────── claim / heartbeat / report ─────────▶  PostgreSQL 17
 scheduler ┘ (lease expiry, timeout backstop)
     └─ notify task ──HTTP + Idempotency-Key──▶ mocknotify ──▶ its own PostgreSQL
```

The API only records intent and reads state; it never runs tasks. PostgreSQL is the
only coordination mechanism: there is no message broker, no in-memory queue, and no
shared files. Python uses synchronous SQLAlchemy Core with psycopg 3, and each
operation runs one short transaction on its own pooled connection. No transaction is
open while a task runs. The spec, with every state transition, is in
[docs/architecture.md](docs/architecture.md).

## Quick start (Windows PowerShell)

You need Docker Desktop. For tests and scripts you also need
[uv](https://docs.astral.sh/uv/) (Python 3.13) and Node 24.

```powershell
git clone https://github.com/rosaiju/relayflow.git
cd relayflow
docker compose up -d --build        # postgres, api, 2 workers, scheduler, mocknotify, dashboard
```

Open **http://127.0.0.1:8080**. All ports bind to localhost only: dashboard 8080,
API 8000 (docs at http://127.0.0.1:8000/docs), mock service 8100, PostgreSQL 5433.

To enable the fault-injection options used by the demos (local only, off by default):

```powershell
$env:RELAYFLOW_ENABLE_FAULT_INJECTION = "1"; docker compose up -d --build
Remove-Item Env:RELAYFLOW_ENABLE_FAULT_INJECTION   # afterwards
```

Stop the stack with `docker compose stop`. `docker compose down -v` also **deletes the
database volume**.

## Demos

| What | Command |
|---|---|
| Automated crash-recovery demo with assertions (kills a worker mid-task, crashes a worker after the notification is sent, restarts PostgreSQL mid-run, restarts every service keeping the volume) | `uv sync; uv run python scripts/demo_recovery.py` |
| Five-minute guided browser demo | [docs/browser-demo.md](docs/browser-demo.md) |
| Benchmarks (throughput, dispatch latency, crash recovery) | `uv run python scripts/bench.py` → [BENCHMARKS.md](BENCHMARKS.md) |

## Run a benchmark locally (fake model, no GPU)

```powershell
docker compose --profile bench up -d --build   # the stack plus a gpu0 worker and a scoring worker
```

The `bench` profile adds two workers: `bench-gpu0` holds the resource `gpu0` and starts
fake model server processes, and `bench-scoring` holds `scoring`. The API reads
benchmark specs and data from `benchmarks/fake/` (mounted read-only at `/bench`); set
`RELAYFLOW_BENCH_DIR` to a directory outside the repository for real data.

Start a run with the MCP server (below), or directly:

```powershell
Invoke-RestMethod -Method Post -Uri http://127.0.0.1:8000/api/bench/runs -ContentType "application/json" -Body '{"question_set": "fake-10"}'
```

Then open **http://127.0.0.1:8080/bench** for the Benchmarks page, or run
`uv run python -m relayflow.bench status RUN_ID`. Starting the same question set with
the same models again returns the same run instead of starting a second one. This holds
even after that run has finished or been cancelled: each choice of models (all, only
`fake-small`, only `fake-large`) gets one run per database, and a cancelled run cannot be
restarted.

Without Docker for the workers, `uv run python scripts/bench_local.py` runs the same
fake benchmark with real local processes in its own database.

## MCP server: let an AI agent control benchmark runs

`relayflow.bench.mcp_server` is a small [MCP](https://modelcontextprotocol.io) server
(official MCP Python SDK) with four tools:

| tool | what it does |
|---|---|
| `start_run(question_set, models?)` | starts a benchmark run and returns its `run_id`. `question_set` is a spec name such as `fake-10`; `models` is a list of model keys from that spec (all of them if omitted). The same arguments again return the same run (`created: false`). |
| `run_status(run_id)` | progress per model (done, failed, running, remaining, results stored), the worker holding each GPU, the last model loaded there, and the time left (or why it is unknown) |
| `list_runs(limit=20)` | recent benchmark runs, newest first, with their status |
| `cancel_run(run_id)` | cancels a run safely: steps not started are cancelled, results already saved are kept, a step running right now either stops before saving or saves its one answer, and nothing is saved twice. A cancelled run cannot be resumed. |

**How it talks to RelayFlow.** The agent (Claude Code or Claude Desktop) starts the MCP
server as a child process and sends it tool calls over stdin/stdout. The MCP server
turns each tool call into ordinary HTTP requests to the RelayFlow API
(`RELAYFLOW_API_URL`, default `http://127.0.0.1:8000`), the same API the dashboard
uses, and passes the answer back. It has no database connection, keeps no state and
never runs benchmark steps itself. The API only writes the request into PostgreSQL
(for example "this run exists, these 21 steps are waiting"); the GPU and scoring
workers find that work in the database and do it. So the chain is: agent → MCP
server → HTTP → API → PostgreSQL ← workers.

```
start_run   → POST /api/bench/runs
run_status  → GET  /api/bench/runs/{id}
list_runs   → GET  /api/bench/runs
cancel_run  → GET  /api/bench/runs/{id}, POST /api/runs/{id}/cancel, GET /api/bench/runs/{id}
```

**Connect it to Claude Code** (from the repository root, with the stack running):

```powershell
claude mcp add relayflow-bench -e RELAYFLOW_API_URL=http://127.0.0.1:8000 -- uv --directory "$PWD" run python -m relayflow.bench.mcp_server
claude mcp list        # relayflow-bench should show as connected
```

Then ask, for example: *"Start the fake-10 benchmark with only fake-small, then tell me
its progress."* Remove it with `claude mcp remove relayflow-bench`.

**Connect it to Claude Desktop**: add this to `claude_desktop_config.json`
(Windows: `%APPDATA%\Claude\claude_desktop_config.json`; Settings → Developer → Edit
Config opens it), with your clone's path, then restart Claude Desktop:

```json
{
  "mcpServers": {
    "relayflow-bench": {
      "command": "uv",
      "args": ["--directory", "C:\\path\\to\\relayflow", "run", "python", "-m", "relayflow.bench.mcp_server"],
      "env": { "RELAYFLOW_API_URL": "http://127.0.0.1:8000" }
    }
  }
}
```

The MCP server needs the API to be running and, to start runs, the API needs
`RELAYFLOW_BENCH_SPEC_DIR` and `RELAYFLOW_BENCH_DATA_DIR` (the Compose stack sets both).
If your `api` container was created before these settings existed, `start_run` fails
with "starting benchmark runs is disabled on this API"; recreate it with
`docker compose up -d --build api`. Runs only make progress while workers holding `gpu0`
and `scoring` are running (the `bench` profile above, or `scripts/bench_local.py`'s own
processes). There is no authentication: keep the API on localhost.

**Check the whole chain automatically** (needs only the Compose PostgreSQL):

```powershell
uv run python scripts/mcp_smoke.py
```

It starts the MCP server exactly as Claude Code does (`uv --directory … run python -m
relayflow.bench.mcp_server`, over stdio), plus its own API on port 8011, scheduler, gpu0
worker and scoring worker, in its own database (`relayflow_mcp_smoke`; the demo
database is not touched). Then it calls all four tools on the fake benchmark and exits 0
only if every check passes.

## Tests

```powershell
uv sync
uv run pytest -m "not integration"     # unit tests, no database
uv run pytest                          # everything: needs the compose postgres on 127.0.0.1:5433
uv run ruff format --check . ; uv run ruff check . ; uv run mypy
cd frontend; npm ci; npm run typecheck; npm run build
npx playwright install chromium; npx playwright test   # needs the stack running with fault injection
cd ..; $env:RELAYFLOW_STACK_TESTS="1"; uv run pytest tests/stack -v   # disposable Compose project: PostgreSQL outage > lease, API-only restart
```

Integration tests use real PostgreSQL, never SQLite. `tests/correctness/` was written
by an independent test agent working from the specification. It covers competing
claims, lock-ordering interleavings, stale ownership, subprocess crashes,
notification crashes after the effect, and connection termination. It found a real
claim/cancel deadlock, which is now fixed (see [docs/spec-review.md](docs/spec-review.md)).
[docs/correctness.md](docs/correctness.md) maps every guarantee to its tests.

## Limitations (deliberate or known)

- **At-least-once, not exactly-once.** A task can run twice: after a crash between
  its effect and the acknowledgement, or after a slow worker loses its lease. Tokens
  protect RelayFlow's own tables, but they cannot stop a stale process from calling
  an external service. Duplicate *logical* effects are avoided only when the receiver
  implements idempotency, as the mock service does.
- Timeouts and cancellation are cooperative, because Python threads cannot be killed.
  A handler that ignores its context keeps its worker slot until it returns, and the
  scheduler's timeout backstop re-queues the task.
- Idle workers are woken by PostgreSQL LISTEN/NOTIFY: a ready task was picked up after 23 to
  24 ms on average instead of 255 to 293 ms with polling alone (one laptop, 2026-12-23).
  Notifications are only hints and can be lost, so workers also poll every 0.5 s by default.
  They do not raise throughput, which is limited by PostgreSQL transactions; see the measured numbers in
  [BENCHMARKS.md](BENCHMARKS.md).
- No authentication, authorization or multi-tenancy. It runs on localhost only and is
  not hardened for hosting. Inputs are bounded (64 KiB run input, 20 000-character
  documents).
- Python has no race detector comparable to Go's `-race`. Concurrency is checked with
  multi-thread and multi-process tests, deterministic lock interleavings and SQL
  invariant checks, which is strong evidence but not proof.
- It has only been verified on the environments listed in [STATUS.md](STATUS.md).

## Documentation

[Documentation index](docs/README.md) · [Architecture & spec](docs/architecture.md) · [Correctness map](docs/correctness.md) ·
[Spec review](docs/spec-review.md) ·
[Benchmarks](BENCHMARKS.md) · [Status](STATUS.md)

## Credits

The design draws on well-known public patterns rather than on any copied code:
PostgreSQL's documentation on `SELECT … FOR UPDATE SKIP LOCKED` and row-level lock
modes, the queue-in-Postgres approach popularized by projects like Que and
graphile-worker, lease/fencing-token ideas from Martin Kleppmann's *Designing
Data-Intensive Applications*, and the "equal jitter" backoff from the AWS
Architecture Blog post "Exponential Backoff and Jitter". No code was borrowed from
those projects. Libraries: FastAPI, SQLAlchemy, Alembic, psycopg, Pydantic, httpx,
React, React Router, Vite and Playwright.
