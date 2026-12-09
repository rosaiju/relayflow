# RelayFlow — instructions for agents

Educational durable workflow engine in Python (FastAPI + PostgreSQL) with a React
dashboard. Not production software. Read `STATUS.md` first, then
`docs/architecture.md` (the specification; code must match it).

## Scope
- Feature freeze (2026-10-01) **lifted by the user on 2026-11-18** for benchmark runs
  (spec v1.3, section 12). That work (`feat/benchmark-runner`, Steps 1-5) was merged into
  `main` on 2026-12-09 (PR #1). Work one step at a time; the user reviews each step before
  anything is pushed. Never push without their approval.
- **Branches:** `main` is the base branch. Start new work on a new feature branch created
  from an up-to-date `main` (`git switch main; git pull; git switch -c feat/<name>`), never
  on `main` itself or on the old `feat/benchmark-runner`.
- **Benchmark data never enters git**: no questions, answer keys or model outputs
  (`scripts/check_no_benchmark_data.py`; hooks via `git config core.hooksPath .githooks`).
  Only the synthetic `benchmarks/fake/` fixtures (ids `fake/...`) are committed.
- Benchmark numbers in docs must be measured, never estimated; leave a TODO otherwise.
- Nothing is installed or run on the lab server without the user's approval.
- Orchestration is implemented here: no Celery/Temporal/Hatchet/Prefect or other engine.
- PostgreSQL is the only coordination mechanism. Never AnchorDB, never SQLite in tests.
- The API never executes tasks (no FastAPI BackgroundTasks for durable work).
- Only registered task types run; no shell commands or user-supplied code.
- Guarantee is at-least-once. Never claim exactly-once.
- Fault injection stays opt-in (`RELAYFLOW_ENABLE_FAULT_INJECTION=1`), tests/demos only.
- Dev services bind to 127.0.0.1. No auth, no public hosting, no real data.
- Keep separate from AnchorDB (`../anchordb`).

## Commands (from repo root; Windows Git Bash or PowerShell)
```
docker compose up -d --build            # full stack; dashboard http://127.0.0.1:8080
uv sync                                 # Python 3.13 env from uv.lock
uv run pytest -m "not integration"      # unit tests
uv run pytest                           # all tests (needs postgres on 127.0.0.1:5433)
uv run ruff format --check . ; uv run ruff check . ; uv run mypy
cd frontend; npm ci; npm run typecheck; npm run build; npx playwright test
uv run python scripts/demo_recovery.py  # automated crash-recovery demo (Docker)
RELAYFLOW_STACK_TESTS=1 uv run pytest tests/stack -v   # disposable project "relayflow-stacktest"
uv run python scripts/bench.py          # benchmarks (do not run alongside tests)
uv run python scripts/bench_local.py    # fake 2-model x 10-item LLM benchmark, real processes
uv run python -m relayflow.bench status RUN_ID   # benchmark progress per model
uv run python scripts/mcp_smoke.py      # MCP server end to end over stdio (own DB, API on 8011)
uv run python scripts/crash_test.py --write-md   # crash test (~7 min; disposable postgres container on 15434)
```
Never run `docker compose down -v` on the demo project unless the user asks: it deletes the
database volume. (The stack tests' `down -v` is scoped to `-p relayflow-stacktest` only.)

## Commit and push rules
- Commit each meaningful, verified change with a descriptive message. Push only after the
  user has reviewed it (see Scope).
- `main` must stay coherent (tests/lint pass). Unfinished work goes on a feature branch made
  from `main`.
- Review staged files for credentials, private data, databases, `node_modules`,
  build output, and binaries before committing.
- Never rewrite history, change commit dates, create empty commits, or change
  global git config. Repo-local author: `Rohan Sainju <rosaiju@users.noreply.github.com>`.
- The repository `rosaiju/relayflow` is **public** (made public 2026-10-01 at the user's request, after a
  full-history scan for secrets and personal data). Never commit secrets, `.env` files or local data.
- Record unverified or skipped checks honestly in `STATUS.md`.
