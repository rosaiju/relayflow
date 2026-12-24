# RelayFlow status

_Last updated: 2026-12-23._ Read this first when resuming work.

## Current work: crash test with a real model (branch `feat/real-model-crash-test`, from `feat/listen-notify`, not pushed)

**Done on 2026-12-23 (UTC: until 2026-12-24 01:08).** Not merged and not pushed: that is the user's decision.
`feat/listen-notify` was pushed and is open as PR #6 (CI passed). This branch is based on it.

**Real model** (lab server, RTX 4500 Ada; Ornith-1.5-35B-A3B; the 30 questions, spec and
`RELAYFLOW_*` settings of the 2026-12-09 run; a new database per trial on the existing PostgreSQL).
Full table and crash log: `benchmarks/crash_results.md`, part B.

| Check | Result |
|---|---|
| short trial first: 3 questions, `kill_worker_and_bridge` | passed: 3/3 answers and scores identical; the real llama-server inherits the marker; the orphan was stopped by the next load; GPU 1 back to 14 MiB |
| baseline, 30 questions | 2165.1 s; answers and scores 30/30 identical to the 2026-12-09 run, 20/30 correct |
| seeds 1-3, 18 crashes (15 while generating, 3 while scoring) | every trial: 30/30 results, no duplicates, none missing, answers and scores 30/30 identical to the baseline, 5 steps redone, 0 manual retries |
| cost per trial | 453.4 / 491.1 / 447.4 GPU-worker seconds lost; 52.3 to 54.1 s per model load; 635.2 / 676.8 / 635.5 s longer than the baseline |
| afterwards | no test process left, GPU 1 at 14 MiB, port 8191 free |

- **Difference from the baseline:** the reasoning text of the judge gpt-oss-20b was identical on
  only 4/9 judged answers in seeds 2 and 3 (9/9 in seed 1). Two uninterrupted runs also agree on
  only 4/9, so a crash is not needed for it. Verdicts were identical 9/9 in every run.
- A model load took 52 to 54 s here and 93.7 s on 2026-12-09. The cause was not checked.
- GPU memory was once still in use just after a killed llama-server counted as gone, and free at the
  next reading 3 s later. It could matter for a reload that skips the SHA-256 check (not tested).
- Still on the server: the test folder (repository, own environment, logs with model outputs) and
  6 databases named `relayflow_crash_...`. The only Python environment created is in that folder.

**Synthetic harness, no GPU** (separate from the results above):

| Check (2026-12-23) | Result |
|---|---|
| `crash_test_research.py --fake`, seeds 1-3, with the final crash order; one Linux container per seed, each with its own baseline | every trial: 6 crashes, 10/10 results, answers and scores identical to the baseline, no process left |
| ruff, mypy --strict, data guard (Linux) | pass |
| pytest, Linux containers, PostgreSQL 17 | 254 passed, 2 skipped (stack tests, opt-in) |
| pytest, Windows 11 (earlier the same day) | 237 passed, 19 skipped (17 research tests that need Linux, 2 stack tests) |

**How it works:**
- `scripts/crash_test_research.py`: no Docker, its own new databases on an existing PostgreSQL,
  kills by handle or by pid after checking a marker in `/proc`, refuses to start on a busy GPU.
- One worker holds `gpu0` and `scoring` (the judges need the GPU), so "kill the scoring worker"
  means killing that worker while the score step runs.
- Fixed before the run: a killed worker could leave the bridge and llama-server on the GPU (until
  the current question ended, or for good if the bridge died too), and a bridge that died alone
  left its llama-server running. An existing test called `..._leaves_no_server` did not check it.

**Not tested with the real model:** a crash during a model load, a reboot or power cut, a
PostgreSQL outage, killing only the bridge or only llama-server, more than one model per run.

## Previous work: LISTEN/NOTIFY (branch `feat/listen-notify`, from `main` at `112088c`, open as PR #6)

Goal (user, 2026-12-23): replace idle polling with PostgreSQL `LISTEN/NOTIFY`, keep polling as
the fallback, and measure the difference. Spec v1.5 (`docs/architecture.md` 6.11, 7.1).

| Check (2026-12-23) | Result |
|---|---|
| ruff format/check | pass |
| mypy --strict | pass on Linux; on Windows 2 errors in `bench/research.py` (`os.killpg`), also on `main` |
| pytest, Linux container, PostgreSQL 17 | 248 passed, 2 skipped (stack tests, opt-in) |
| pytest, Windows 11 | 238 passed, 2 skipped, 10 failed: the research-backend tests, which need POSIX (they start a process in `/tmp`); the 9 unit tests among them fail the same way on `main` |
| new tests, `correctness/test_wakeup_notifications.py` | 13 passed; each of 4 deliberately broken copies (no notification, flag cleared after the claim, no due time, no check after reconnect) failed the test meant for it |
| stack tests (disposable project) | 2 passed after a change to the test (below) |
| `scripts/crash_test.py`, seeds 1-3, 21 crashes | every trial passed: 20/20 results and scores identical to the baseline, no invariant violations. Run beside the stack tests, so its times are not published; `benchmarks/crash_results.md` keeps the 2026-11-19 measurement |
| `scripts/bench.py` before and after | mean dispatch latency 255/293 ms → 23/24 ms; throughput: no measurable difference (`BENCHMARKS.md`) |

- `tests/stack/test_api_restart.py` failed on this branch **and on untouched `main`**: its 10 s
  task ended before the browser had started and the API had stopped. The window is now 25 s;
  no assertion changed.
- `test_resources.py` counted advisory locks of the whole server, so it failed when another
  test database was in use at the same time. It now counts its own database only.
- The benchmarks ran on battery with other projects' containers running (`BENCHMARKS.md`).
- Not tested: many workers (more than 4) woken at once, a connection pooler such as PgBouncer
  between worker and PostgreSQL (transaction pooling does not support `LISTEN`).

## Previous work: real LLM integration (branch `feat/real-llm-integration`), merged into `main`

Goal (user, 2026-12-09): replace the fake model with the real research backend and scoring
on the lab GPU server (RTX 4500 Ada), calling the research code where it lives on the server
(not copied here), then run Ornith-1.5-35B-A3B on 30 panel questions with the frozen
settings and compare with the stored run. Spec v1.4 (`docs/architecture.md` section 12).

**Lab server setup (2026-12-09):**
- **PostgreSQL** for RelayFlow runs and tests: Docker Compose is not installed on the server,
  so the user started only the `postgres` service with an equivalent `docker run` (container
  `relayflow-postgres`, image `postgres:17-alpine`, volume `relayflow_pgdata`, the
  `docker/postgres-init` scripts, 127.0.0.1:5433). It has no restart policy (Compose has
  none either): **after a reboot, start it again with `sudo docker start relayflow-postgres`.**
  The `lab` user cannot use Docker itself; these commands need the user's `sudo`.
- **Driver deviation.** Before this work the server ran with a half-applied driver upgrade
  (packages 595.112.07 since 2026-12-04, kernel module still 595.99.02; `nvidia-smi` failed).
  The user rebooted the server on 2026-12-09. Checked afterwards: kernel 6.8.0-147-generic,
  NVIDIA kernel module and `nvidia-smi` 595.112.07, GPU idle. The stored research run this
  work compares against (2026-10-29) ran on the same kernel with NVIDIA **595.99.02**
  (package history and that boot's kernel log). So every real-model result from this branch
  uses a newer NVIDIA driver (595.112.07) than the reference run; other system packages
  (e.g. libc6) were also upgraded on 2026-12-09. llama.cpp build, model files and frozen
  settings are unchanged (below).

**Checked on the lab server, no GPU used (2026-12-09):**

| Check | Result |
|---|---|
| ruff, mypy --strict, full pytest before any change (Linux, PostgreSQL 17.12 in the `docker run` container) | pass; 221 passed, 2 skipped (stack tests, opt-in) |
| Research frozen files vs their recorded SHA-256 (question subset, item file, Ornith chat template, copied harness modules, llama.cpp commit `fb4b2737a` = b11349) | all match |
| SHA-256 of the Ornith GGUF and both judge GGUFs (gpt-oss-20b, Qwen3.8-27B) vs their recorded hashes | all match (checked before the reboot) |
| Bridge against the real harness: `hello`, `items` | imports run unchanged in the research Python 3.13; reported hashes equal the stored run's records; 250 items |
| Adapter scoring of the stored 250 Ornith answers without judges vs the stored verdicts | identical for all 185 that need no judge (deterministic scorers, code sandbox, unscorable statuses); the 65 judged ones correctly `UNJUDGED` in this check |

**First real-model run through RelayFlow (lab server, RTX 4500 Ada, 2026-12-09, 17:05–17:44 UTC).**
Ornith-1.5-35B-A3B on 30 questions of the frozen 250-question panel (GPQA 12, LiveCodeBench 4,
SimpleQA 5, HLE 5, MuSR 2, CRUXEval 2), selected with `scripts/research_items.py --seed 20261209`;
the paper's frozen settings via the research harness, nothing tuned; one worker holding `gpu0`
and `scoring`, plus the scheduler. Compared with the stored research run on the same 30
questions (full report with item ids: on the lab server, outside git):

| | stored run (2026-10-29) | RelayFlow run |
|---|---|---|
| accuracy | 20/30 | 20/30 |
| right/wrong verdicts changed | | 0 |
| answers byte-identical to stored (reasoning + final) | | 30/30 |
| statuses | 28 OK, 2 budget-truncated (1 loop, 1 answer allowance) | the same |
| seconds per question, mean / median (generation) | 66.7 / 27.8 | 66.8 / 27.8 |
| decode speed, median | 117.0 tok/s | 116.9 tok/s |
| retries (harness) / RelayFlow attempts not succeeded | 0 | 0 / 0 (31 attempts: 30 + score) |
| failures | 0 | 0 |
| model load | 42/42 layers, 19,902.9 MiB, KV 307.19 MiB; llama-server load 5.52 s | identical layout; llama-server load 5.03 s; whole load step 93.7 s including the bridge start and a full GGUF SHA-256 check |
| GPU telemetry, generation (5 s samples) | 2,915 samples, max 20,632 MiB, util median 93 %, max 77 °C | 398 samples, 0 errors, max 20,616 MiB, util median 92 %, max 77 °C, power median 151 W |
| run time | | 38.7 min (generation 35.1, judging + scoring 3.6) |

- Judges: both judges' labels identical to the stored ones on all 9 judged answers, and the
  Qwen3.8-27B judge's text is identical 9/9. gpt-oss-20b's text differs: see the open question.
- Deviations from the stored run: NVIDIA driver 595.112.07 (was 595.99.02), llama-server port
  8191 (was 8184), RelayFlow's shuffled question order (each request starts from scratch), and
  only these 30 answers judged in the judge session.
- `nvidia-smi` showed only the frozen llama-server on the GPU during generation; the scorer
  unloaded Ornith before the judges loaded; no GPU process was left afterwards.
- Not tested on real hardware in this run: a crash or restart in the middle of it (done on
  2026-12-23, see the top), more than one model per run, other models,
  the API/MCP path and dashboard with the research backend (the run was submitted with
  `python -m relayflow.bench submit`).

**Open question (user decision 2026-12-10: not investigated for now).** gpt-oss-20b as judge:
same verdicts as the stored run on 9/9 answers, but its reasoning text differed on 8/9 (same
request payload, temperature 0, same seed). Cause unknown. Unlikely: JIT recompilation of
the GPU code at load (the llama.cpp CUDA library has native sm_89 code for all its kernels).
Still possible: the newer driver itself, and anything else that changed on the server since
the stored run. **Checked on 2026-12-23:** its text is not identical from run to run on this build
and driver either (4/9 between two uninterrupted runs), so the driver is not needed to explain
the difference. Not checked: why, and whether it depends on what the server processed before. Answering it needs another judge run, which the
user has deferred.

**Inkling 2 Mini compatibility (2026-12-10, desk check only, approved by the user).** Sources and
llama.cpp code read, nothing downloaded or built, no GPU used. Result (full report on the lab
server, outside git): neither b11349 nor b11454 supports the model (`inkling2_loop`
architecture, first in b12600); the KV cache at 23,552 tokens with q8_0 was calculated, not
measured. Waiting for the user's decision on build, GGUF and protocol questions.

## Previous work: MCP verification (branch `feat/mcp-verification`): merged into `main` through PR #2

Goal: confirm the benchmark MCP server works from Claude Code on Windows, with the fake
benchmark only (Docker `bench` profile deliberately not used; lab server not touched).

**Automated checks, done by Claude Code on 2026-12-09 (Windows 11, PowerShell 5.1, Claude
Code 2.1.340, uv 0.11.3, mcp 2.3.0):**

| Check | Result |
|---|---|
| README's `claude mcp add relayflow-bench -e RELAYFLOW_API_URL=http://127.0.0.1:8000 -- uv --directory "$PWD" run python -m relayflow.bench.mcp_server`, run in Windows PowerShell 5.1 | works as written: `--` reaches `claude.exe`; stored in local scope (`~/.claude.json`, not in the repo) |
| `claude mcp get relayflow-bench` / `claude mcp list` | `Connected` (Claude Code starts the server and completes the MCP handshake) |
| `scripts/mcp_smoke.py` (new): MCP client over stdio → server launched with the same `uv --directory` command → own API on 8011 → own database → real scheduler, gpu0 and scoring workers, fake models | 12/12 checks passed: four tools listed; `start_run` creates, repeats return the same run, unknown set is a tool error; `run_status` followed run A to `succeeded`, 10/10 results; `list_runs` includes it; `cancel_run` refuses the finished run; run B cancelled mid-run, ended `cancelled` with 1 result kept; restarting B returns the cancelled run; no invariant violations |
| ruff, mypy --strict, pytest before each commit | pass; 221 passed, 2 skipped (stack tests, opt-in) |

Bugs and setup problems found and fixed:
1. `pyproject.toml` allowed `mcp>=1.20`, but the server imports `mcp.server.mcpserver`,
   which 1.x lacks (checked: 1.26.0 fails to import, 2.0.0 works). Now `mcp>=2.0,<3`.
   The lock already pinned 2.3.0, so lock-based installs were not affected.
2. The local demo stack's `api` container dated from 2026-11-20, before the `/bench` mount
   and `RELAYFLOW_BENCH_*` settings, so `start_run` could not have worked against it.
   Recreated with `docker compose up -d --build api` (and the scheduler); README now says
   so. `mocknotify` was crash-looping because `mocknotify-db` was not running; started.
3. README did not say that the same question set and models return the same run even
   after it finished or was cancelled (the spec did). Added.

**Tool calls from a Claude Code session, done by Claude Code on 2026-12-09:** the four
registered `relayflow-bench` MCP tools, called directly by the agent (no API calls,
scripts or CLI in their place) against the demo Compose stack (API on 8000, demo
database), with two local workers started for the test (`python -m relayflow.worker`:
`gpu0`/`bench.generate` and `scoring`/`bench.score`, concurrency 1, fake models, data
and specs from `benchmarks/fake`):

| Check | Result |
|---|---|
| `start_run("fake-10", ["fake-small"])` | `created: true`, run `ada6e89b…` |
| same call again | `created: false`, same run id (no duplicate) |
| `run_status`, polled | `running` (model load 2.24 s shown) → `succeeded` in ~9 s: 10/10 done, 10 results stored, scores 5 correct, 3 incorrect, 2 pending; score step succeeded |
| `list_runs(5)` | lists the run as `succeeded`, 10/10 steps |
| `cancel_run` on the succeeded run | refused as a tool error ("already succeeded … Nothing was changed") |
| `start_run("fake-10-crash", ["fake-large"])`, `cancel_run` once `run_status` showed 2 results stored and 1 step running | `cancelling`, kept 2 results, 1 step still running → `cancelled` at 14:53:16.5 UTC (the last `run_status` before the cancel read the clock at 14:53:13.0, so at most 3.5 s after it) with 3 results stored (the running step finished first and stored its one result, as documented); a second `cancel_run` was refused ("already cancelled") |
| Read-only check of the demo database afterwards | run A 10 results, run B 3 results (fake/001, 004, 005), one per (model, item); run B tasks 3 succeeded, 8 cancelled (7 generation + score); `check_invariants`: no violations; worker logs had no errors |

No bugs found in this pass. Observation, not changed (matches spec 12, "remaining = not
yet succeeded, failed or cancelled"): `run_status` has no per-model `cancelled` count, so
the cancelled run shows `total 10, done 3, failed 0, remaining 0` and the 7 cancelled
steps are not visible in the numbers. Adding a `cancelled` field is the user's decision.
The workers were stopped with a hard kill (`taskkill /T /F`, which also ended the fake
model server); their `workers` rows stay `active` with a stale heartbeat, and
`GET /api/workers` reports both `healthy: false`. Logs:
`crash-runs/mcp-manual-20261209T145223Z/` (ignored by git). Not verified at all yet:
Claude Desktop config, the Docker `bench` profile.

**Scores of the successful run (5 correct, 3 incorrect, 2 pending) are expected, not a
scoring bug.** Checked 2026-12-09: `fake/004` and `fake/009` are `fake_student` items,
which the spec's `pending_benchmarks` leaves at `PENDING_SCORING` by design (student
questions need a sandbox). The fake model answers wrong on purpose when a hash of (model,
item, seed) is at or above its `skill` (60 for `fake-small`). Recomputing `fake_answer`
with the run's seed (20260929) reproduced all 10 stored answers exactly, and comparing
them with `fake_key.json` by hand gives the same verdicts as the stored scores: 001, 003,
007, 008, 010 correct; 002 (65 vs 58), 005 (182 vs 175), 006 (109 vs 106) incorrect.

**Pre-merge review of the branch (2026-12-09):** diff against `main` read in full
(CLAUDE.md, README, STATUS, `pyproject.toml`, `uv.lock`, `scripts/mcp_smoke.py`). README
claims checked against code: the "disabled on this API" message (`api/app.py`), one run
per model choice and no restart after cancel (`bench/spec.py`, idempotency key per model
choice). Scan of the whole branch diff: no IP other than 127.0.0.1, no email, personal
path or name, no keys or tokens (only the existing local Postgres placeholder
`relayflow:relayflow`); `check_no_benchmark_data.py --tree HEAD` clean; commits authored
with the noreply address. Fixed: `mcp_smoke.py` kept the parent's handle to each process
log open (closed now; smoke test rerun, 12/12 passed, no processes left).

## Durable LLM benchmark runs: Steps 1-5 merged into `main` (2026-12-09)

The user lifted the feature freeze on 2026-11-18 to run their LLM benchmarks (the research
repo `rosaiju/morgan-research-advisory`) durably on the lab GPU server. Plan: Step 1
benchmark workflow → Step 2 crash testing → Step 3 dashboard view → Step 4 MCP server →
Step 5 README. Each step is reviewed by the user before anything is pushed.

**Merged.** `feat/benchmark-runner` was pushed on 2026-12-09 and merged into `main` through
PR #1 (https://github.com/rosaiju/relayflow/pull/1) with a merge commit (`284542b`), at the
user's request. Before merging: a scan of every commit on the branch found no lab-server
IP, API keys, tokens or real benchmark data (only the local Postgres placeholder password
and the synthetic `benchmarks/fake/` fixtures); `check_no_benchmark_data.py` passed; the
branch had no conflicts with `main`; local pytest 221 passed, 2 skipped (stack tests,
opt-in); and the PR's GitHub Actions CI passed (backend, frontend, browser e2e +
crash-recovery demo). Still not done: nothing has run on the lab server or with a real
model. The step notes below are kept as recorded at the time.

**Step 1 (benchmark workflow): done, merged 2026-12-09.** Spec v1.3
(`docs/architecture.md` section 12 and the changelog). Verified on Windows 11 + Docker
Desktop on 2026-11-18:

| Check | Result |
|---|---|
| ruff format/check, mypy --strict (44 source files) | pass |
| pytest, real PostgreSQL 17 | 198 passed, 2 skipped (stack tests, opt-in) |
| `tests/integration/test_bench_run.py` repeated | 3/3 runs, 8/8 each |
| `scripts/bench_local.py` (real processes: scheduler, gpu0 worker, scoring worker; fake models; 2 models x 10 items) | succeeded: 20 results, 20 scores (13 correct, 3 incorrect, 4 pending), 2 model loads, 21 attempts, no invariant violations, all processes exited 0. 19.2 s with 1 GPU slot, 13.0 s with 2 (single runs, fake model) |
| `scripts/check_no_benchmark_data.py --tree HEAD` | clean |

Bugs found while building Step 1 (all fixed, with regression tests):
1. **Pre-existing on `main`:** `import relayflow.definitions` as the first import of a
   process failed (circular import through `relayflow.engine`). Hidden because existing
   entry points import other modules first. `tests/unit/test_imports.py`.
2. The worker's resource-lock connection went back to the pool on release, so the
   PostgreSQL advisory lock was not released (and another worker in the same process
   could re-enter it). The connection is now detached from the pool.
   `tests/integration/test_resources.py`.
3. Windows: a venv `python.exe` is a launcher, so a child's pid differs from the
   interpreter's; the fake model server is now identified by a random token.

Not yet done or verified:
- Nothing has run on the lab server (Ubuntu, RTX 4500 Ada). No llama.cpp backend or
  research scorer exists yet; they will be plugin modules outside this repository.
- Whether llama.cpp with a fixed seed reproduces identical text after a restart is
  unmeasured (Step 2 will measure it; the fake model is deterministic by construction).

**Step 2 (crash testing): done, merged 2026-12-09.**
`scripts/crash_test.py` runs an uninterrupted baseline, then one trial per seed with
random hard kills (GPU worker, scoring worker, scheduler) and simulated reboots (every
process and model server killed, PostgreSQL SIGKILLed with `docker kill`) in a disposable
PostgreSQL container. Measured 2026-11-19 UTC per `report.json` (seeds 1-3, 21 crashes): every trial succeeded
with 20/20 results and scores identical to the baseline, no duplicates, no invariant
violations, no model server left running. Full numbers: `benchmarks/crash_results.md`.
- Finding: a lost lease counts as an attempt, so a step hit by 3 crashes fails (seed 2);
  the run then needs a manual retry. Kept as specified; flagged for the user.
- Harness bug found and fixed before the measured run: its process scan matched its own
  PowerShell command line (it counted itself as a leftover model server).

**Step 3 (dashboard view): done, merged 2026-12-09.** `d80e8fb`
(status, API, spec), `37a7f3a` (dashboard). `GET /api/bench/runs[/{id}]` and the
Benchmarks page (`/bench`): per model done/failed/running/remaining and mean measured
seconds per item; per resource the healthy worker holding it, the run's last model load,
the steps running there; time left = remaining x measured mean / slots, `unknown` with
the reason until measured (spec 12, Progress). Verified 2026-11-20, Windows 11:

| Check | Result |
|---|---|
| ruff format/check, mypy --strict (45 source files) | pass |
| pytest, real PostgreSQL 17 | 204 passed, 2 skipped (stack tests, opt-in) |
| frontend `tsc -b`, `vite build` | pass |
| Playwright, 6 tests (5 existing + Benchmarks page) | 6 passed, against the Vite dev server proxying to the Compose API: the dashboard container could not bind 8080 (held by another local project's container), so nginx was not in the path |
| Live: `bench_local.py --spec fake-10-crash.json --gpu-slots 1`, page screenshotted mid-run (light, dark, 390 px wide) | run OK; holder, last load, running step and estimate shown; no console errors, no horizontal overflow |

Finding (measured once, fake model): an item's `wall_seconds` includes the model load it
triggered, so the estimate runs high while a model has few results: 60.3 s shown when
`fake-large` had 1 result, 29.6 s actual (the other 9 items averaged 3.25 s). Documented
on the page and in the spec; a fix is the user's decision.

**Step 4 (benchmark API + MCP server): done, merged 2026-12-09.** `2716381` (`POST /api/bench/runs`), `578f303` (MCP server); covered by `tests/integration/test_mcp_server.py` in the test runs below.

**Step 5 (README + Compose `bench` profile): done, merged 2026-12-09.** README covers the
benchmark runner, the crash results (table copied unchanged from
`benchmarks/crash_results.md`, checked with `diff`; fake model only), running it, the
dashboard and the MCP server. `docker-compose.yml` adds the opt-in `bench` profile
(`bench-gpu0`, `bench-scoring`) and mounts `RELAYFLOW_BENCH_DIR` (default
`benchmarks/fake`) read-only at `/bench`. Verified 2026-12-09, Windows 11:

| Check | Result |
|---|---|
| ruff format/check, mypy --strict (46 source files) | pass |
| pytest, real PostgreSQL 17 | 221 passed, 2 skipped (stack tests, opt-in) |
| `docker compose config -q` | pass |

Not verified: `docker compose --profile bench up` was not started and no run went
through the Compose bench workers; the README's `claude mcp add` and Claude Desktop
config were not tried end to end; no Benchmarks-page screenshot is in `docs/images`
(the README does not show one). Frontend unchanged, Playwright not rerun.

## Earlier state (2026-10-01): complete, feature-frozen

Feature development was frozen until 2026-11-18 (above).

| # | Milestone | Commit |
|---|---|---|
| 1–2 | Spec (state machines, every transition), schema with DB-enforced invariants, engine, worker, scheduler, mock service, API, Compose stack, unit and integration tests | `c550a36` |
| 3 | Independent correctness suite (test agent); claim/cancel deadlock found and fixed; spec v1.1 | `159ba43` |
| 4 | React/TypeScript dashboard + Playwright e2e | `a4dad8c` |
| 5 | Crash-recovery demo, benchmarks, CI, documentation | `064da3b`, `40c6fff` |
| follow-ups | Stack tests for a PostgreSQL outage longer than the lease and an API-only restart; receiver gets its own database; dashboard proxy re-resolves the API; final verification in a disposable environment | `fa5803b`, `2e39c2e`, final closeout commit (see `git log`) |

Repository (public since 2026-10-01): https://github.com/rosaiju/relayflow, default branch `main`.

### Academic Advisor integration: isolated, not part of `main`

A separate session explored running Academic Advisor work through RelayFlow:
- In this repo it lives only on the **local** branch `integration/academic-advisor`
  (3 commits on top of `2e39c2e`). It has never been pushed and is not merged; `main`
  contains none of it.
- The Academic Advisor team repository (`C:\Users\rohan\advisor-ai`, remote
  `rosaiju/multimodal-academic-advisor`) has no commits since 2026-10-01, no relayflow
  branch locally or on its remote, and a clean working tree. That experiment left one
  local stash entry there, with its content kept in a separate clone that has no
  remote (`C:\Users\rohan\advisor-relayflow-lab\advisor-ai`).
- Nothing in that repository was modified or pushed by the RelayFlow closeout.
- 2026-11-18: its two generic commits (external task types; type-restricted claims) were
  cherry-picked onto `feat/benchmark-runner` (`2531a93`, `90f3102`). Nothing
  Advisor-specific was taken.

## Final verification (2026-10-01, closeout pass)

All of the following were run in this pass on Windows 11 + Docker Desktop (WSL2).
CI (GitHub Actions, ubuntu-latest) runs the same checks on every push to `main`.

| Check | Result |
|---|---|
| `ruff format --check`, `ruff check`, `mypy --strict` (34 source files) | pass |
| pytest (unit 38 + integration/correctness 112, real PostgreSQL 17; stack tests skipped unless enabled) | 150 passed, 2 skipped |
| Frontend `tsc -b` + `vite build` | pass |
| Playwright e2e, 5 tests (Chromium), against the demo stack with fault injection | 5 passed (again after the proxy fix) |
| `scripts/demo_recovery.py` (8 asserted steps: killed worker, crash after notification delivery, PostgreSQL restart mid-run, full restart keeping the volume) | passed |
| Stack test G40 `test_postgres_outage_longer_than_lease` (disposable project) | 3/3 consecutive passes, then 2/2 after the CI-found proxy fix |
| Stack test G41 `test_api_only_restart_while_workers_continue` (disposable project) | 3/3 consecutive passes after fixing the bug it found, then 2/2 after the CI-found proxy fix (below) |
| Demo database not reset | earliest run (2026-10-01 19:09:08 UTC) still present; the run count only grew (2390 → 2396, the runs added by e2e and the demo) |
| `scripts/bench.py` | **not rerun.** Nothing on the measured path changed (engine, worker, scheduler, benchmark script); BENCHMARKS.md results from 2026-10-01 stand |

**Stack tests run in a disposable environment.** `tests/stack` uses its own Compose
project (`relayflow-stacktest`, ports 15433/18000/18100/18080), created empty and
removed with its volumes afterwards. The demo stack (project `relayflow`, volumes
`relayflow_pgdata` and `relayflow_mocknotify-data`) is never touched. Enable with
`RELAYFLOW_STACK_TESTS=1`.

### Bugs found by verification (all fixed, no assertions weakened)
1. `doc.report` read a non-direct dependency's output. Found by the first live run.
2. Claim/cancel deadlock (`FOR UPDATE` vs the foreign-key `KEY SHARE` lock). Found by
   the independent test agent (D1 in `docs/spec-review.md`).
3. The worker heartbeat thread could overwrite the final `stopped` status. Found in
   code review.
4. The first benchmark measured the client's submission speed. Discarded and redesigned.
5. The mock receiver shared RelayFlow's PostgreSQL server, so an engine database
   outage also took the "external" service down. It now has its own server.
6. The dashboard proxy (nginx) resolved `api` once at startup, so recreating only the
   API container returned 502. Found while running the site.
7. **The dashboard's connection indicator stayed "Connected" during an API outage**
   behind the proxy: the proxy's 502 HTML page failed JSON parsing, and the previous
   state was kept. Found by G41 in this pass (the test failed at "no DOWN within 30s");
   fixed in `frontend/src/components/Layout.tsx`.
8. **Linux only, found by CI** (run 36944143147 failed both stack tests): with the API
   container stopped, requests through the dashboard proxy hung past 10 s, because
   nginx kept the stopped container's address and waited out its 60 s default connect
   timeout. Windows refuses the connection, so it passed locally. Fixed with
   `proxy_connect_timeout 2s`. The test now requires an answer within 5 s and accepts
   502 or 504 (both mean the proxy could not reach the API). The second CI failure in
   that run was a cascade: the next test submitted before the restarted API was ready.
   Each stack test now waits for full readiness. The rerun on `b40ebbd` passed.

The outage test's earlier flaky runs (3 of 13, before 2026-10-01's fixes) came from the
test harness: `compose up --wait` exiting during API recovery (confirmed), plus one
failure whose output was not captured (cause unconfirmed; most likely the
synchronization window with a graceful `stop`). The test now uses `kill` and readiness
polling. Since then it has passed every local run (5 earlier, 5 in this pass); its only
failure in CI was the cascade described in bug 8.

## Genuine remaining gaps

- **Process crash is not power loss.** All crash testing kills processes (worker
  containers, `os._exit`, SIGKILL of the PostgreSQL server process, backend
  termination); the OS and disk survive. Durability under power loss, torn writes or
  disk failure depends on PostgreSQL's WAL/fsync and hardware and is not tested.
- A graceful PostgreSQL shutdown lasting longer than the lease is not tested
  separately; only the SIGKILL outage is (G40).
- Execution is at-least-once by design. A duplicate external effect is prevented only
  by receivers that implement idempotency, as the mock service does.
- Timeouts and cancellation are cooperative.
- Verified environments: Windows 11 + Docker Desktop, and GitHub Actions ubuntu-latest.
  Benchmarks come from one laptop.
- Hard-killed workers stay `active` in the `workers` table; staleness is derived when
  the table is read.
- `fastapi.testclient` emits a Starlette deprecation warning about `httpx`; it is
  harmless at the pinned versions.

## Resuming

```powershell
cd C:\Users\rohan\projects\relayflow
docker compose up -d --build                     # dashboard http://127.0.0.1:8080
uv sync; uv run pytest                           # needs the compose postgres on 5433
$env:RELAYFLOW_STACK_TESTS="1"; uv run pytest tests/stack -v   # disposable project
```
Follow `CLAUDE.md` for the commit/push rules.
