"""Crash test for benchmark runs: kill processes at random points, simulate reboots, resume.

    uv run python scripts/crash_test.py [--seeds 1 2 3] [--crashes 6] [--write-md]

Runs one uninterrupted baseline and then one crash trial per seed, all with the same spec
(default benchmarks/fake/fake-10-crash.json: 2 fake models x 10 synthetic items) and real
processes: a scheduler, a gpu0 worker and a scoring worker. During a trial, at random
moments (seeded), it injects one of:

  kill_gpu_worker      hard kill (TerminateProcess / SIGKILL) of the gpu0 worker; its model
                       server survives as an orphan, like an orphaned llama-server
  kill_scoring_worker  hard kill of the scoring worker (once deliberately while scoring runs)
  kill_scheduler       hard kill of the scheduler
  reboot               hard kill of every RelayFlow process and every model server, SIGKILL of
                       PostgreSQL (docker kill), then everything is started again

and restarts the killed processes after a random downtime. If a step fails because crashes
used up its attempts, the harness retries the run as an operator would (and records it).

Checks per trial: the run succeeds; exactly one stored result and one score per (model,
item); the result content (sha256) and the scores equal the baseline's; every database
invariant holds; no model server is left running. Measures crashes injected, attempts lost,
steps redone, model reloads, orphans reaped, work kept at each crash (completed steps that
were not redone) and the time added compared with the baseline.

PostgreSQL runs in a disposable container (relayflow-crashtest-pg, 127.0.0.1:15434,
postgres:17-alpine), removed at the end; the demo and test databases are never touched.
Logs and report.json go to crash-runs/crash-<time>/ (gitignored). --write-md writes
benchmarks/crash_results.md from the measured report.
"""

from __future__ import annotations

import argparse
import contextlib
import json
import os
import platform
import random
import signal
import subprocess
import sys
import time
from collections import Counter
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import IO, Any
from uuid import UUID

from sqlalchemy import Engine, create_engine, text
from sqlalchemy.exc import DBAPIError

ROOT = Path(__file__).resolve().parents[1]
CONTAINER = "relayflow-crashtest-pg"
IMAGE = "postgres:17-alpine"
PORT = 15434
SERVER = f"postgresql+psycopg://relayflow:relayflow@127.0.0.1:{PORT}"
KINDS = ["kill_gpu_worker", "kill_scheduler", "kill_scoring_worker", "reboot"]
WEIGHTS = [55, 15, 10, 20]
WIN = sys.platform == "win32"
REAL_MODEL_MARKER = (
    "\n<!-- real model: everything below is kept when the fake part is rewritten -->\n"
)


def log(msg: str) -> None:
    print(msg, flush=True)


# --------------------------------------------------------------------------- PostgreSQL


def docker(*args: str, check: bool = True) -> subprocess.CompletedProcess[str]:
    return subprocess.run(["docker", *args], capture_output=True, text=True, check=check)


def wait_for_postgres(timeout: float = 90) -> float:
    t0 = time.monotonic()
    while True:
        eng = create_engine(f"{SERVER}/postgres", connect_args={"connect_timeout": 2})
        try:
            with eng.connect() as conn:
                conn.execute(text("SELECT 1"))
            return time.monotonic() - t0
        except DBAPIError:
            if time.monotonic() - t0 > timeout:
                raise
            time.sleep(0.3)
        finally:
            eng.dispose()


def postgres_create() -> None:
    docker("rm", "-f", CONTAINER, check=False)
    docker(
        "run", "-d", "--name", CONTAINER,
        "-e", "POSTGRES_USER=relayflow", "-e", "POSTGRES_PASSWORD=relayflow",
        "-p", f"127.0.0.1:{PORT}:5432", IMAGE,
    )  # fmt: skip
    wait_for_postgres()


def recreate_database(name: str) -> str:
    admin = create_engine(f"{SERVER}/postgres", isolation_level="AUTOCOMMIT")
    with admin.connect() as conn:
        conn.execute(text(f'DROP DATABASE IF EXISTS "{name}" WITH (FORCE)'))
        conn.execute(text(f'CREATE DATABASE "{name}"'))
    admin.dispose()
    return f"{SERVER}/{name}"


# --------------------------------------------------------------------------- model servers


def fake_server_pids(state_dir: Path) -> list[int]:
    """Pids of every fake model server process of this trial (loading or serving)."""
    needle = "relayflow.bench.fake_model"
    if WIN:
        ps = (
            "Get-CimInstance Win32_Process | Where-Object { $_.CommandLine -like "
            f"'*{needle}*' -and $_.CommandLine -like '*{state_dir}*' -and $_.ProcessId -ne $PID }} | "
            "ForEach-Object { $_.ProcessId }"
        )
        out = subprocess.run(
            ["powershell", "-NoProfile", "-Command", ps], capture_output=True, text=True
        ).stdout
    else:
        out = subprocess.run(
            ["pgrep", "-f", f"^[^ ]*python[^ ]* -m {needle} .*{state_dir}"],
            capture_output=True,
            text=True,
        ).stdout
    return [int(p) for p in out.split()]


def kill_pids(pids: list[int]) -> None:
    for pid in pids:
        with contextlib.suppress(OSError):
            os.kill(pid, getattr(signal, "SIGKILL", signal.SIGTERM))  # Windows: TerminateProcess


# --------------------------------------------------------------------------- processes


@dataclass
class Proc:
    role: str
    name: str
    popen: subprocess.Popen[bytes]
    log: IO[bytes]


class Cluster:
    """The scheduler, the gpu0 worker and the scoring worker of one trial."""

    def __init__(self, env: dict[str, str], log_dir: Path, gpu_slots: int, scorer_res: str):
        self.env, self.log_dir = env, log_dir
        self.gpu_slots, self.scorer_res = gpu_slots, scorer_res
        self.incarnation: Counter[str] = Counter()
        self.procs: dict[str, Proc] = {}
        self.events: list[dict[str, Any]] = []

    def _spec(self, role: str, name: str) -> tuple[str, dict[str, str]]:
        if role == "scheduler":
            return "relayflow.scheduler", self.env
        worker = {
            "RELAYFLOW_WORKER_NAME": name,
            "RELAYFLOW_WORKER_TASK_TYPES": "bench.generate" if role == "gpu0" else "bench.score",
            "RELAYFLOW_WORKER_RESOURCES": "gpu0" if role == "gpu0" else self.scorer_res,
            "RELAYFLOW_WORKER_CONCURRENCY": str(self.gpu_slots) if role == "gpu0" else "1",
        }
        if role == "gpu0":
            worker["RELAYFLOW_WORKER_GROUP_HOLD_SECONDS"] = "60"
        return "relayflow.worker", self.env | worker

    def start(self, role: str) -> None:
        self.incarnation[role] += 1
        name = f"{role}-w{self.incarnation[role]}"
        module, env = self._spec(role, name)
        out = (self.log_dir / f"{name}.log").open("wb")
        popen = subprocess.Popen(
            [sys.executable, "-m", module],
            env=env,
            stdout=out,
            stderr=subprocess.STDOUT,
            creationflags=subprocess.CREATE_NEW_PROCESS_GROUP if WIN else 0,
            start_new_session=not WIN,
        )
        self.procs[role] = Proc(role, name, popen, out)

    def start_all(self) -> None:
        for role in ("scheduler", "gpu0", "scoring"):
            self.start(role)

    def kill(self, role: str) -> str:
        p = self.procs[role]
        p.popen.kill()  # TerminateProcess on Windows, SIGKILL elsewhere: no cleanup runs
        p.popen.wait()
        p.log.close()
        return p.name

    def check(self, t: float) -> None:
        """Restart a process that exited on its own. Exit 3 = its resource was still locked
        (the killed predecessor's PostgreSQL session not yet gone); anything else is
        unexpected and recorded as such."""
        for role, p in list(self.procs.items()):
            code = p.popen.poll()
            if code is None:
                continue
            p.log.close()
            kind = "resource_busy_at_start" if code == 3 else "unexpected_exit"
            self.events.append({"t": round(t, 1), "kind": kind, "name": p.name, "code": code})
            log(f"  {p.name} exited {code} ({kind}); restarting")
            time.sleep(1)
            self.start(role)

    def stop_all(self) -> dict[str, int | None]:
        codes: dict[str, int | None] = {}
        for p in self.procs.values():
            if p.popen.poll() is None:
                p.popen.send_signal(signal.CTRL_BREAK_EVENT if WIN else signal.SIGTERM)
        for p in self.procs.values():
            try:
                codes[p.name] = p.popen.wait(timeout=60)
            except subprocess.TimeoutExpired:
                p.popen.kill()
                codes[p.name] = p.popen.wait()
            p.log.close()
        return codes


# --------------------------------------------------------------------------- one trial


def scalar_rows(engine: Engine, sql: str, **params: Any) -> list[dict[str, Any]]:
    with engine.connect() as conn:
        return [dict(r) for r in conn.execute(text(sql), params).mappings()]


def db_now(engine: Engine) -> datetime | None:
    try:
        with engine.connect() as conn:
            value: datetime = conn.execute(text("SELECT clock_timestamp()")).scalar_one()
            return value
    except DBAPIError:
        return None


def running_steps(engine: Engine, run_id: str) -> list[str]:
    try:
        rows = scalar_rows(
            engine,
            "SELECT t.task_key, a.worker_id FROM tasks t JOIN attempts a "
            "ON a.id = t.current_attempt_id WHERE t.run_id = :r AND t.status = 'running' "
            "ORDER BY t.task_key",
            r=run_id,
        )
    except DBAPIError:
        return []
    return [f"{r['task_key']}@{r['worker_id'].split(':')[0]}" for r in rows]


def run_trial(
    label: str, seed: int | None, args: argparse.Namespace, spec: dict[str, Any], out: Path
) -> dict[str, Any]:
    from relayflow.bench.status import bench_status
    from relayflow.db import make_engine
    from relayflow.engine import ops
    from relayflow.testing import check_invariants

    log_dir = out / label
    log_dir.mkdir()
    state_dir = log_dir / "fake-gpu"
    db_url = recreate_database(f"crash_{label}")
    env = dict(os.environ) | {
        "RELAYFLOW_DATABASE_URL": db_url,
        "RELAYFLOW_BENCH_DATA_DIR": str(args.spec.parent.resolve()),
        "RELAYFLOW_BENCH_FAKE_DIR": str(state_dir),
        "PYTHONUNBUFFERED": "1",
    }
    subprocess.run([sys.executable, "-m", "relayflow.migrate"], env=env, check=True)
    scorer_res = spec.get("scorer", {}).get("resource", "scoring")
    cluster = Cluster(env, log_dir, args.gpu_slots, scorer_res)
    cluster.start_all()
    t0 = time.monotonic()
    submitted = subprocess.run(
        [sys.executable, "-m", "relayflow.bench", "submit", str(args.spec)],
        env=env, check=True, capture_output=True, text=True,
    ).stdout  # fmt: skip
    run_id = json.loads(submitted)["run_id"]
    engine = make_engine(db_url, pool_size=2)
    rng = random.Random(seed) if seed is not None else None
    crashes: list[dict[str, Any]] = []
    manual_retries: list[float] = []
    next_at = t0 + (rng.uniform(*args.interval) if rng else 0)
    scoring_hit = False
    status: dict[str, Any] | None = None
    log(f"[{label}] run {run_id}, seed {seed}")

    def crash(kind: str, note: str = "") -> None:
        assert rng is not None
        t = time.monotonic() - t0
        at = db_now(engine)
        in_flight = running_steps(engine, run_id)
        killed: list[str] = []
        servers_killed = 0
        if kind == "reboot":
            killed = [cluster.kill(r) for r in ("gpu0", "scoring", "scheduler")]
            pids = fake_server_pids(state_dir)
            kill_pids(pids)
            servers_killed = len(pids)
            docker("kill", CONTAINER)  # SIGKILL: no shutdown checkpoint
            engine.dispose()
        else:
            role = {"kill_gpu_worker": "gpu0", "kill_scheduler": "scheduler",
                    "kill_scoring_worker": "scoring"}[kind]  # fmt: skip
            killed = [cluster.kill(role)]
        downtime = rng.uniform(*args.downtime)
        time.sleep(downtime)
        db_ready = None
        if kind == "reboot":
            docker("start", CONTAINER)
            db_ready = round(wait_for_postgres(), 2)
            cluster.start_all()
        else:
            cluster.start({"kill_gpu_worker": "gpu0", "kill_scheduler": "scheduler",
                           "kill_scoring_worker": "scoring"}[kind])  # fmt: skip
        crashes.append(
            {
                "t": round(t, 1),
                "db_time": at.isoformat() if at else None,
                "kind": kind,
                "note": note,
                "killed": killed,
                "in_flight": in_flight,
                "model_servers_killed": servers_killed,
                "downtime_seconds": round(downtime, 2),
                "postgres_ready_seconds": db_ready,
            }
        )
        log(f"  t={t:6.1f}s CRASH {kind} {note} killed={killed} in_flight={in_flight}")

    try:
        while time.monotonic() - t0 < args.timeout:
            cluster.check(time.monotonic() - t0)
            try:
                status = bench_status(engine, UUID(run_id))
            except DBAPIError:
                status = None
            if status and status["status"] == "succeeded":
                break
            if status and status["status"] == "failed":
                log(f"  run failed ({status['error']}); manual retry")
                ops.retry_run(engine, UUID(run_id))
                manual_retries.append(round(time.monotonic() - t0, 1))
                continue
            if rng and status and status["status"] == "running":
                score = status["score_step"] or {}
                if score.get("status") == "running" and not scoring_hit:
                    scoring_hit = True
                    crash("kill_scoring_worker", "(while scoring)")
                elif len(crashes) < args.crashes and time.monotonic() >= next_at:
                    crash(rng.choices(KINDS, WEIGHTS)[0])
                    next_at = time.monotonic() + rng.uniform(*args.interval)
            time.sleep(0.25)
        elapsed = time.monotonic() - t0
    finally:
        exit_codes = cluster.stop_all()
    leftover = fake_server_pids(state_dir)
    kill_pids(leftover)

    report = measure(engine, run_id, crashes)
    problems = check_invariants(engine)
    engine.dispose()
    return report | {
        "label": label,
        "seed": seed,
        "run_id": run_id,
        "status": status["status"] if status else None,
        "elapsed_seconds": round(elapsed, 1),
        "crashes": crashes,
        "process_events": cluster.events,
        "manual_retries": manual_retries,
        "invariant_problems": problems,
        "graceful_exit_codes": exit_codes,
        "model_servers_left_running": len(leftover),
    }


def measure(engine: Engine, run_id: str, crashes: list[dict[str, Any]]) -> dict[str, Any]:
    results = scalar_rows(
        engine,
        "SELECT model, item_id, content_sha256, wall_seconds, created_at FROM bench_results "
        "WHERE run_id = :r",
        r=run_id,
    )
    scores = scalar_rows(
        engine,
        "SELECT model, item_id, status, correct FROM bench_scores WHERE run_id = :r",
        r=run_id,
    )
    attempts = scalar_rows(
        engine,
        "SELECT t.task_key, t.task_type, a.status, a.worker_id, a.started_at, a.heartbeat_at, "
        "a.finished_at, a.error FROM attempts a JOIN tasks t ON t.id = a.task_id "
        "WHERE a.run_id = :r ORDER BY a.started_at",
        r=run_id,
    )
    loads = scalar_rows(
        engine,
        "SELECT data FROM events WHERE run_id = :r AND kind = 'model_loaded' ORDER BY id",
        r=run_id,
    )
    gen_steps = scalar_rows(
        engine,
        "SELECT count(*) AS n FROM tasks WHERE run_id = :r AND task_type = 'bench.generate'",
        r=run_id,
    )[0]["n"]

    # Attempt-seconds lost: from an attempt's start to the crash that killed its worker.
    kill_time: dict[str, datetime] = {}
    for c in crashes:
        if c["db_time"]:
            for name in c["killed"]:
                kill_time[name] = datetime.fromisoformat(c["db_time"])
    lost = []
    for a in attempts:
        if a["status"] != "lease_expired":
            continue
        end = kill_time.get(a["worker_id"].split(":")[0]) or a["heartbeat_at"]
        lost.append(
            {
                "task_key": a["task_key"],
                "worker": a["worker_id"].split(":")[0],
                "seconds": round(max(0.0, (end - a["started_at"]).total_seconds()), 2),
            }
        )
    # Work kept at each crash: generation results already stored, which were not redone.
    for c in crashes:
        if c["db_time"]:
            at = datetime.fromisoformat(c["db_time"])
            done = [r for r in results if r["created_at"] <= at]
            c["steps_completed_before"] = len(done)
            c["completed_wall_seconds_kept"] = round(sum(float(r["wall_seconds"]) for r in done), 2)
    by_status: Counter[str] = Counter(f"{a['task_type']}:{a['status']}" for a in attempts)
    return {
        "generation_steps": gen_steps,
        "results": len(results),
        "distinct_results": len({(r["model"], r["item_id"]) for r in results}),
        "scores": len(scores),
        "digests": {f"{r['model']}|{r['item_id']}": r["content_sha256"] for r in results},
        "score_map": {f"{s['model']}|{s['item_id']}": [s["status"], s["correct"]] for s in scores},
        "scores_by_status": dict(Counter(s["status"] for s in scores)),
        "attempts": len(attempts),
        "attempts_by_status": dict(sorted(by_status.items())),
        "attempts_lost": lost,
        "steps_redone": sorted({x["task_key"] for x in lost}),
        "attempts_failed_other": [
            {"task_key": a["task_key"], "error": (a["error"] or "")[:160]}
            for a in attempts
            if a["status"] in ("failed", "timed_out")
        ],
        "model_loads": len(loads),
        "model_load_seconds": round(sum(float(e["data"]["seconds"]) for e in loads), 2),
        "orphans_reaped": sum(len(e["data"].get("orphans_reaped", [])) for e in loads),
        "generation_wall_seconds": round(sum(float(r["wall_seconds"]) for r in results), 2),
    }


# --------------------------------------------------------------------------- report


def compare(trial: dict[str, Any], base: dict[str, Any]) -> dict[str, Any]:
    keys = set(base["digests"])
    return {
        "digests_match": sum(trial["digests"].get(k) == v for k, v in base["digests"].items()),
        "digests_total": len(keys),
        "scores_match": sum(trial["score_map"].get(k) == v for k, v in base["score_map"].items()),
        "scores_total": len(base["score_map"]),
        "time_added_seconds": round(trial["elapsed_seconds"] - base["elapsed_seconds"], 1),
    }


def trial_ok(t: dict[str, Any]) -> bool:
    n = t["generation_steps"]
    c = t.get("vs_baseline")
    return (
        t["status"] == "succeeded"
        and t["results"] == t["distinct_results"] == t["scores"] == n
        and not t["invariant_problems"]
        and t["model_servers_left_running"] == 0
        and all(code == 0 for code in t["graceful_exit_codes"].values())
        and (c is None or (c["digests_match"] == c["digests_total"] == n
                           and c["scores_match"] == c["scores_total"]))
    )  # fmt: skip


def findings(report: dict[str, Any]) -> list[str]:
    """Statements derived from the measured report only."""
    trials = report["trials"]
    out = []
    for t in trials:
        if not t["manual_retries"]:
            continue
        lost: Counter[str] = Counter(x["task_key"] for x in t["attempts_lost"])
        for key, n in lost.items():
            if n < 3:
                continue
            out.append(
                f"* **Seed {t['seed']}: a step failed on crashes alone.** `{key}` was running on "
                f"the GPU worker in {n} of the crashes. A lost lease counts as a failed attempt "
                "(spec 6.6, 6.7) and the default `max_attempts` is 3, so after its third lost "
                "attempt the step failed: the other steps finished, scoring stayed blocked and "
                "the run ended `failed`. The harness then retried the run, as an operator would "
                "(`retry_run`; Step 4 exposes it as `retry_failed_steps`), which re-ran only "
                f"that step and the scoring ({len(t['manual_retries'])} retry). The final "
                "results still matched the baseline."
            )
    busy = sum(e["kind"] == "resource_busy_at_start" for t in trials for e in t["process_events"])
    other = sum(e["kind"] == "unexpected_exit" for t in trials for e in t["process_events"])
    out.append(
        f"* Restarted GPU workers found the GPU lock still held by a killed predecessor "
        f"{busy} time(s); processes exited unexpectedly {other} time(s)."
    )
    reaped = sum(t["orphans_reaped"] for t in trials)
    failed = sum(len(t["attempts_failed_other"]) for t in trials)
    left = sum(t["model_servers_left_running"] for t in trials)
    out.append(
        f"* {reaped} orphaned model servers left by killed GPU workers were stopped by the "
        f"next model load. Attempts that failed for any reason other than a crash "
        f"(including out of memory): {failed}. Model servers left running after the "
        f"trials: {left}."
    )
    for t in trials:
        hits = sum(c["note"] == "(while scoring)" for c in t["crashes"])
        score_lost = t["attempts_by_status"].get("bench.score:lease_expired", 0)
        out.append(
            f"* Seed {t['seed']}: {hits} kill(s) while scoring, {score_lost} scoring attempt(s) "
            f"lost, {t['scores']} scores stored (one per (model, item))."
        )
    return out


def write_markdown(report: dict[str, Any], path: Path) -> None:
    base, trials = report["baseline"], report["trials"]
    env = report["environment"]
    lines = [
        "# Crash test results: benchmark runs",
        "",
        "## Part A: fake model",
        "",
        f"Measured {report['date']} (UTC) by `scripts/crash_test.py` (seeds "
        f"{', '.join(str(t['seed']) for t in trials)}). Every number below comes from that "
        "run's `report.json`; nothing is estimated.",
        "",
        "**What ran.** The fake LLM benchmark `benchmarks/fake/fake-10-crash.json`: 2 fake "
        f"models x 10 synthetic items = {base['generation_steps']} generation steps plus one "
        "score step, with real processes (scheduler, a gpu0 worker with "
        f"{report['gpu_slots']} slots, a scoring worker) and PostgreSQL 17 in a disposable "
        "container. The fake model is a separate server process (3 s load, about 1.5 to 4.5 s "
        "per item); it is not a GPU and not llama.cpp.",
        "",
        f"**Environment.** {env['platform']}, Python {env['python']}, `{IMAGE}`, lease "
        f"{env['lease_seconds']} s, heartbeat {env['heartbeat_seconds']} s.",
        "",
        "**Crashes.** At random moments (seeded), one of: hard kill of the gpu0 worker (its "
        "model server survives as an orphan); hard kill of the scoring worker (in every trial "
        "once while scoring was running); hard kill of the scheduler; or a simulated reboot "
        "(hard kill of every RelayFlow process and model server, then SIGKILL of PostgreSQL "
        "with `docker kill`, then a restart of everything). Killed processes restart after a "
        f"random downtime of {report['downtime'][0]} to {report['downtime'][1]} s.",
        "",
        "## Results",
        "",
        "| | baseline | " + " | ".join(f"seed {t['seed']}" for t in trials) + " |",
        "|---|---|" + "---|" * len(trials),
    ]

    def row(name: str, fn: Any) -> None:
        lines.append(f"| {name} | {fn(base)} | " + " | ".join(str(fn(t)) for t in trials) + " |")

    def kinds(t: dict[str, Any]) -> str:
        c = Counter(x["kind"] for x in t["crashes"])
        return ", ".join(f"{n} {k}" for k, n in sorted(c.items())) or "0"

    row("run status", lambda t: t["status"])
    row("crashes injected", lambda t: len(t["crashes"]))
    row("by kind", kinds)
    row(
        "stored results / distinct (model, item)",
        lambda t: f"{t['results']} / {t['distinct_results']}",
    )
    row("scores", lambda t: t["scores"])
    row(
        "results identical to baseline (sha256)",
        lambda t: f"{t['vs_baseline']['digests_match']}/{t['vs_baseline']['digests_total']}"
        if "vs_baseline" in t else "reference",
    )  # fmt: skip
    row(
        "scores identical to baseline",
        lambda t: f"{t['vs_baseline']['scores_match']}/{t['vs_baseline']['scores_total']}"
        if "vs_baseline" in t else "reference",
    )  # fmt: skip
    row("attempts in total", lambda t: t["attempts"])
    row("attempts lost to crashes (lease expired)", lambda t: len(t["attempts_lost"]))
    row("steps redone (distinct)", lambda t: len(t["steps_redone"]))
    row("attempt-seconds lost", lambda t: round(sum(x["seconds"] for x in t["attempts_lost"]), 1))
    row("other failed attempts", lambda t: len(t["attempts_failed_other"]))
    row("steps failed, then manual run retry", lambda t: len(t["manual_retries"]))
    row("model loads (seconds)", lambda t: f"{t['model_loads']} ({t['model_load_seconds']})")
    row("orphan model servers reaped", lambda t: t["orphans_reaped"])
    row("model servers left running at the end", lambda t: t["model_servers_left_running"])
    row("invariant violations", lambda t: len(t["invariant_problems"]))
    row("wall time (s)", lambda t: t["elapsed_seconds"])
    row(
        "time added vs baseline (s)",
        lambda t: t["vs_baseline"]["time_added_seconds"] if "vs_baseline" in t else "-",
    )
    row("all checks", lambda t: "pass" if t["ok"] else "FAIL")
    lines += [
        "",
        "## Crash log",
        "",
        "*Kept* = generation steps already stored when the crash happened, and the "
        "generation seconds they had cost; none of them ran again. *Lost in flight* = steps "
        "that were running on the killed process(es) and had to run again.",
        "",
        "| seed | t (s) | crash | lost in flight | kept: steps (s) | downtime (s) |",
        "|---|---|---|---|---|---|",
    ]
    for t in trials:
        for c in t["crashes"]:
            lines.append(
                f"| {t['seed']} | {c['t']} | {(c['kind'] + ' ' + c['note']).strip()} | "
                f"{sum(x.split('@')[1] in c['killed'] for x in c['in_flight'])} | "
                f"{c.get('steps_completed_before', '?')} "
                f"({c.get('completed_wall_seconds_kept', '?')}) | {c['downtime_seconds']} |"
            )
    kept = sum(c.get("completed_wall_seconds_kept", 0) for t in trials for c in t["crashes"])
    lost = sum(x["seconds"] for t in trials for x in t["attempts_lost"])
    reload_extra = (
        sum(t["model_load_seconds"] for t in trials) - len(trials) * base["model_load_seconds"]
    )
    lines += [
        "",
        "## Work kept and work lost",
        "",
        f"Over {sum(len(t['crashes']) for t in trials)} crashes in {len(trials)} trials:",
        "",
        f"* **kept:** {round(kept, 1)} generation-seconds of completed steps were not run "
        "again, summed over the crashes. This is the work that a runner restarting from "
        "scratch after each crash would have repeated; it is computed from the measured "
        "time of each stored step, not by running such a runner;",
        f"* **lost:** {round(lost, 1)} attempt-seconds of steps that were in flight when "
        f"killed, plus {round(reload_extra, 1)} s of extra model loading compared with the "
        "baseline.",
        "",
        "These are seconds of the fake model on a laptop, not GPU-hours.",
        "",
        "## Findings",
        "",
        *findings(report),
        "",
        "## Limitations",
        "",
        "* **Fake model only.** Nothing in part A ran on a GPU or with llama.cpp; what a crash "
        "costs there is the subject of part B.",
        "* **Compared with what.** *Kept* compares with restarting the whole run. The research "
        "runner already resumes from its own per-item JSONL file, so against it the gain is "
        "not this work but automatic restarts, retries, one stored result per (model, item) "
        "enforced by PostgreSQL, orphan cleanup and the GPU lock.",
        "* **Identical results** hold here because the fake model is deterministic. They say "
        "nothing about llama.cpp (part B).",
        "* **A process kill is not a power cut.** PostgreSQL is SIGKILLed, but the host OS "
        "and disk survive; durability under power loss depends on PostgreSQL's WAL and fsync "
        "and the hardware, and is not tested.",
        "* Execution is at-least-once: a step killed in flight runs again. Only one result "
        "per (model, item) is stored.",
        "* One machine, a few trials: the times are single measurements, not averages.",
        "",
    ]
    # The real-model section is written by hand from crash_test_research.py: never drop it.
    old = path.read_text(encoding="utf-8") if path.exists() else ""
    _, marker, kept_section = old.partition(REAL_MODEL_MARKER)
    path.write_text("\n".join(lines) + marker + kept_section, encoding="utf-8", newline="\n")


def main() -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawTextHelpFormatter
    )
    parser.add_argument("--spec", type=Path, default=ROOT / "benchmarks/fake/fake-10-crash.json")
    parser.add_argument("--seeds", type=int, nargs="+", default=[1, 2, 3])
    parser.add_argument("--crashes", type=int, default=6, help="random crashes per trial")
    parser.add_argument("--interval", type=float, nargs=2, default=[6.0, 15.0])
    parser.add_argument("--downtime", type=float, nargs=2, default=[0.5, 4.0])
    parser.add_argument("--gpu-slots", type=int, default=2)
    parser.add_argument("--timeout", type=float, default=900)
    parser.add_argument("--write-md", action="store_true")
    parser.add_argument("--keep-postgres", action="store_true")
    parser.add_argument(
        "--from-report", type=Path, help="only rewrite crash_results.md from a report.json"
    )
    args = parser.parse_args()
    if args.from_report:
        report = json.loads(args.from_report.read_text(encoding="utf-8"))
        write_markdown(report, ROOT / "benchmarks" / "crash_results.md")
        log("wrote benchmarks/crash_results.md")
        return 0
    spec = json.loads(args.spec.read_text(encoding="utf-8"))

    from relayflow.config import Settings

    settings = Settings()
    stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
    out = ROOT / "crash-runs" / f"crash-{stamp}"
    out.mkdir(parents=True)
    log(f"logs in {out}")
    postgres_create()
    try:
        base = run_trial("baseline", None, args, spec, out)
        base["ok"] = trial_ok(base)
        log(f"[baseline] {base['status']} in {base['elapsed_seconds']} s, ok={base['ok']}")
        trials = []
        for seed in args.seeds:
            t = run_trial(f"seed{seed}", seed, args, spec, out)
            t["vs_baseline"] = compare(t, base)
            t["ok"] = trial_ok(t)
            log(
                f"[seed{seed}] {t['status']} in {t['elapsed_seconds']} s, "
                f"{len(t['crashes'])} crashes, {len(t['attempts_lost'])} attempts lost, "
                f"{t['vs_baseline']}, ok={t['ok']}"
            )
            trials.append(t)
    finally:
        if not args.keep_postgres:
            docker("rm", "-f", CONTAINER, check=False)
    report = {
        "date": time.strftime("%Y-%m-%d", time.gmtime()),
        "spec": str(args.spec.relative_to(ROOT)),
        "gpu_slots": args.gpu_slots,
        "interval": args.interval,
        "downtime": args.downtime,
        "environment": {
            "platform": f"{platform.system()} {platform.release()}",
            "python": platform.python_version(),
            "lease_seconds": settings.lease_seconds,
            "heartbeat_seconds": settings.heartbeat_seconds,
        },
        "baseline": base,
        "trials": trials,
    }
    (out / "report.json").write_text(json.dumps(report, indent=1, default=str), encoding="utf-8")
    ok = base["ok"] and all(t["ok"] for t in trials)
    if args.write_md:
        write_markdown(report, ROOT / "benchmarks" / "crash_results.md")
        log("wrote benchmarks/crash_results.md")
    log("OK" if ok else "FAILED")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
