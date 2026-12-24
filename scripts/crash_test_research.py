"""Crash test with a real model: the "research" backend (spec 12), no Docker, PostgreSQL untouched.

    # GPU host (see --help): a baseline, then one crash trial per seed
    python scripts/crash_test_research.py --server-url URL --spec SPEC.json --out DIR
    # short check first: 3 questions, one crash
    python scripts/crash_test_research.py ... --limit 3 --seeds 1 --crashes 1 --no-scoring-crash
    # Linux, no GPU: the same script against the synthetic harness in tests/fixtures
    python scripts/crash_test_research.py --server-url URL --fake --out DIR

`--server-url` (or RELAYFLOW_CRASHTEST_SERVER_URL) is an existing PostgreSQL server without a
database name. Every trial creates its own new database there (relayflow_crash_<time>_<label>);
nothing existing is opened, changed or dropped, and PostgreSQL is never stopped.

One worker holds gpu0 and scoring, because the LLM judges need the GPU, so killing the scoring
worker means killing that worker while the score step runs. Crashes (seeded order and times):

  kill_worker             SIGKILL the worker only; its bridge must notice and stop llama-server
  kill_worker_and_bridge  SIGKILL both, so llama-server is a real orphan for the next load
  kill_worker_tree        SIGKILL worker, bridge and llama-server together
  kill_scheduler          SIGKILL the scheduler
  kill_scoring            SIGKILL the worker while the score step runs (once per trial)

Only processes this script started are ever signalled: the worker and the scheduler by the
handles they were started with, the bridge and model server by pid after checking in /proc
that they carry this trial's marker (relayflow.bench.procs). Nothing is matched by name.

It refuses to start, and stops between trials, if any other process is using a GPU. Answers
that differ after a crash are reported, not treated as noise. The output directory holds model
outputs and hashes of them: keep it outside git. Only `summary.md` (aggregates) may be shared.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import platform
import random
import signal
import subprocess
import sys
import time
from collections import Counter
from pathlib import Path
from typing import Any
from uuid import UUID

from sqlalchemy import Engine, create_engine, text
from sqlalchemy.exc import DBAPIError

from crash_test import Cluster, compare, db_now, log, measure, running_steps, scalar_rows
from relayflow.bench import procs

ROOT = Path(__file__).resolve().parents[1]
WORKER_KINDS = ("kill_worker", "kill_worker_and_bridge", "kill_worker_tree")
DECK = [*WORKER_KINDS, "kill_scheduler", "kill_worker"]


class ResearchCluster(Cluster):
    """The scheduler and one worker holding gpu0 and scoring."""

    def _spec(self, role: str, name: str) -> tuple[str, dict[str, str]]:
        if role == "scheduler":
            return "relayflow.scheduler", self.env
        return "relayflow.worker", self.env | {
            "RELAYFLOW_WORKER_NAME": name,
            "RELAYFLOW_WORKER_TASK_TYPES": "bench.generate,bench.score",
            "RELAYFLOW_WORKER_RESOURCES": f"gpu0,{self.scorer_res}",
            "RELAYFLOW_WORKER_CONCURRENCY": "1",
        }

    def start_all(self) -> None:
        for role in ("scheduler", "gpu0"):
            self.start(role)


# --------------------------------------------------------------------------- the GPU


def smi(query: str) -> list[str]:
    out = subprocess.run(
        ["nvidia-smi", query, "--format=csv,noheader,nounits"],
        capture_output=True,
        text=True,
        timeout=30,
    )
    if out.returncode != 0:
        raise SystemExit(f"nvidia-smi failed: {out.stdout.strip()[:200]}")
    return [line.strip() for line in out.stdout.splitlines() if line.strip()]


def require_free_gpu() -> None:
    users = smi("--query-compute-apps=pid,used_memory")
    if users:
        raise SystemExit(f"a GPU is in use by {len(users)} process(es); not starting")


def gpu_memory_mib() -> list[int]:
    return [int(float(x)) for x in smi("--query-gpu=memory.used")]


# --------------------------------------------------------------------------- one trial


def create_database(server: str, name: str) -> str:
    admin = create_engine(f"{server}/postgres", isolation_level="AUTOCOMMIT")
    try:
        with admin.connect() as conn:
            conn.execute(text(f'CREATE DATABASE "{name}"'))  # fails if it exists: never reused
    finally:
        admin.dispose()
    return f"{server}/{name}"


def phase_of(engine: Engine, run_id: str, worker: str, in_flight: list[str]) -> str:
    if any(s.startswith("score@") for s in in_flight):
        return "scoring"
    if not in_flight:
        return "idle"
    loaded = scalar_rows(
        engine,
        "SELECT 1 FROM events WHERE run_id = :r AND kind = 'model_loaded' AND worker_id LIKE :w",
        r=run_id,
        w=f"{worker}:%",
    )
    return "generating" if loaded else "loading model"


def kill_worker(cluster: ResearchCluster, kind: str, work: Path) -> dict[str, Any]:
    """Hard-kill the worker, with its bridge and model server as `kind` says."""
    worker = cluster.procs["gpu0"].popen.pid
    mine = {p: m for p, m in procs.marked(work).items() if m.owner_pid == worker}
    bridges = [p for p in mine if procs.parent(p) == worker]
    servers = [p for p in mine if p not in bridges]
    targets = {
        "kill_worker_and_bridge": bridges,
        "kill_worker_tree": bridges + servers,
    }.get(kind, [])
    if targets:  # freeze first, so that no process can clean up after another one
        for pid in [worker, *targets]:
            os.kill(pid, signal.SIGSTOP)
    for pid in targets:
        os.kill(pid, signal.SIGKILL)
    t0 = time.monotonic()
    name = cluster.kill("gpu0")
    # A frozen process has no say in this; the others get 10 s to notice and exit.
    while any(procs.alive(p) for p in mine) and time.monotonic() - t0 < 10:
        if kind == "kill_worker_and_bridge" and time.monotonic() - t0 > 2:
            break  # the orphan is meant to survive until the next load
        time.sleep(0.05)
    survivors = [p for p in mine if procs.alive(p)]
    return {
        "killed": [name],
        "bridges": len(bridges),
        "model_processes": len(servers),
        "survivors": len(survivors),
        "gone_after_seconds": None if survivors else round(time.monotonic() - t0, 2),
    }


def run_trial(
    label: str, seed: int | None, args: argparse.Namespace, spec_file: Path, out: Path, stamp: str
) -> dict[str, Any]:
    from relayflow.bench.status import bench_status
    from relayflow.db import make_engine
    from relayflow.engine import ops
    from relayflow.testing import check_invariants

    require_free_gpu()
    memory_before = gpu_memory_mib()
    log_dir = out / label
    work = log_dir / "work"
    work.mkdir(parents=True)
    db_url = create_database(args.server_url, f"relayflow_crash_{stamp}_{label}")
    env = dict(os.environ) | {
        "RELAYFLOW_DATABASE_URL": db_url,
        "RELAYFLOW_TASK_MODULES": "relayflow.bench.research",
        "RELAYFLOW_RESEARCH_WORK_DIR": str(work),
        "PYTHONUNBUFFERED": "1",
    }
    subprocess.run([sys.executable, "-m", "relayflow.migrate"], env=env, check=True)
    spec = json.loads(spec_file.read_text(encoding="utf-8"))
    cluster = ResearchCluster(env, log_dir, 1, spec.get("scorer", {}).get("resource", "scoring"))
    rng = random.Random(seed) if seed is not None else None
    deck: list[str] = []
    while rng and len(deck) < args.crashes:  # every kind once before any deck repeats
        deck += rng.sample(DECK, len(DECK))
    crashes: list[dict[str, Any]] = []
    manual_retries: list[float] = []
    status: dict[str, Any] | None = None
    engine = make_engine(db_url, pool_size=2)
    t0 = time.monotonic()
    next_at = t0 + (rng.uniform(*args.interval) if rng else 0)
    score_at: float | None = None
    cluster.start_all()

    def crash(kind: str) -> None:
        assert rng is not None
        t = time.monotonic() - t0
        at = db_now(engine)
        in_flight = running_steps(engine, run_id)
        phase = phase_of(engine, run_id, cluster.procs["gpu0"].name, in_flight)
        if kind == "kill_scheduler":
            done: dict[str, Any] = {"killed": [cluster.kill("scheduler")]}
        else:
            done = kill_worker(cluster, kind, work)
        downtime = rng.uniform(*args.downtime)
        time.sleep(downtime)
        cluster.start("scheduler" if kind == "kill_scheduler" else "gpu0")
        crashes.append(
            {
                "t": round(t, 1),
                "db_time": at.isoformat() if at else None,
                "kind": kind,
                "phase": phase,
                "in_flight": in_flight,
                "downtime_seconds": round(downtime, 2),
            }
            | done
        )
        log(f"  t={t:7.1f}s CRASH {kind} ({phase}) {done}")

    try:
        submitted = subprocess.run(
            [sys.executable, "-m", "relayflow.bench", "submit", str(spec_file)],
            env=env, check=True, capture_output=True, text=True,
        ).stdout  # fmt: skip
        run_id = json.loads(submitted)["run_id"]
        log(f"[{label}] run {run_id}, seed {seed}")
        while time.monotonic() - t0 < args.timeout:
            cluster.check(time.monotonic() - t0)
            try:
                status = bench_status(engine, UUID(run_id))
            except DBAPIError:
                status = None
            state = status["status"] if status else None
            if state == "succeeded":
                break
            if state == "failed":
                assert status is not None
                log(f"  run failed ({status['error']}); manual retry")
                ops.retry_run(engine, UUID(run_id))
                manual_retries.append(round(time.monotonic() - t0, 1))
            elif rng and status:
                now = time.monotonic()
                scoring = (status["score_step"] or {}).get("status") == "running"
                if scoring and not args.no_scoring_crash and score_at is None:
                    score_at = now + rng.uniform(*args.scoring_delay)
                if scoring and score_at is not None and now >= score_at:
                    score_at = float("inf")  # once
                    crash("kill_scoring")
                elif not scoring and len(crashes) < args.crashes and now >= next_at:
                    crash(deck[len(crashes)])
                    next_at = time.monotonic() + rng.uniform(*args.interval)
            time.sleep(0.25)
        elapsed = time.monotonic() - t0
    finally:
        exit_codes = cluster.stop_all()
        leftover = sorted(procs.marked(work))
        procs.kill_and_wait(leftover)

    report = measure(engine, run_id, crashes)
    loads = scalar_rows(
        engine,
        "SELECT CAST(data->>'seconds' AS double precision) AS s FROM events "
        "WHERE run_id = :r AND kind = 'model_loaded' ORDER BY id",
        r=run_id,
    )
    problems = check_invariants(engine)
    engine.dispose()
    time.sleep(1)  # nvidia-smi lags a little behind the exit of a process
    return report | {
        "label": label,
        "seed": seed,
        "run_id": run_id,
        "status": status["status"] if status else None,
        "elapsed_seconds": round(elapsed, 1),
        "crashes": crashes,
        "process_events": cluster.events,
        "manual_retries": manual_retries,
        "load_seconds": [round(x["s"], 1) for x in loads],
        "invariant_problems": problems,
        "graceful_exit_codes": exit_codes,
        "processes_left_running": len(leftover),
        "gpu_processes_after": len(smi("--query-compute-apps=pid,used_memory")),
        "gpu_memory_mib": {"before": memory_before, "after": gpu_memory_mib()},
    }


# --------------------------------------------------------------------------- report


def durable(t: dict[str, Any]) -> bool:
    """What RelayFlow promises after a crash. Identical answers are measured, not promised."""
    n = t["generation_steps"]
    return (
        t["status"] == "succeeded"
        and t["results"] == t["distinct_results"] == t["scores"] == n
        and not t["invariant_problems"]
        and t["processes_left_running"] == 0
        and t["gpu_processes_after"] == 0
    )


def summary(report: dict[str, Any]) -> str:
    base, trials = report["baseline"], report["trials"]
    every = [base, *trials]
    head = ["baseline", *(f"seed {t['seed']}" for t in trials)]
    lines = ["| | " + " | ".join(head) + " |", "|---|" + "---|" * len(head)]

    def row(name: str, fn: Any) -> None:
        lines.append(f"| {name} | " + " | ".join(str(fn(t)) for t in every) + " |")

    def tally(key: str) -> Any:
        return lambda t: (
            ", ".join(f"{n} {k}" for k, n in sorted(Counter(c[key] for c in t["crashes"]).items()))
            or "-"
        )

    def versus(got: str, total: str) -> Any:
        return lambda t: (
            f"{t['vs_baseline'][got]}/{t['vs_baseline'][total]}"
            if "vs_baseline" in t
            else "reference"
        )

    row("run status", lambda t: t["status"])
    row("crashes injected", lambda t: len(t["crashes"]))
    row("by type", tally("kind"))
    row("what was happening", tally("phase"))
    row(
        "stored results / distinct / expected",
        lambda t: f"{t['results']} / {t['distinct_results']} / {t['generation_steps']}",
    )
    row("duplicate results", lambda t: t["results"] - t["distinct_results"])
    row("missing results", lambda t: t["generation_steps"] - t["distinct_results"])
    row("answers identical to the baseline", versus("digests_match", "digests_total"))
    row("scores identical to the baseline", versus("scores_match", "scores_total"))
    row("attempts lost to crashes", lambda t: len(t["attempts_lost"]))
    row("steps redone", lambda t: len(t["steps_redone"]))
    row(
        "GPU-worker seconds lost in those attempts",
        lambda t: round(sum(x["seconds"] for x in t["attempts_lost"]), 1),
    )
    row("other failed attempts", lambda t: len(t["attempts_failed_other"]))
    row("model loads", lambda t: t["model_loads"])
    row("seconds per model load", lambda t: ", ".join(map(str, t["load_seconds"])))
    row("orphans stopped by the next load", lambda t: t["orphans_reaped"])
    row("manual retries", lambda t: len(t["manual_retries"]))
    row("total time (s)", lambda t: t["elapsed_seconds"])
    row("processes left running", lambda t: t["processes_left_running"])
    row("GPU processes afterwards", lambda t: t["gpu_processes_after"])
    row(
        "GPU memory before / after (MiB)",
        lambda t: f"{t['gpu_memory_mib']['before']} / {t['gpu_memory_mib']['after']}",
    )
    row("invariant violations", lambda t: len(t["invariant_problems"]))
    row("durability checks", lambda t: "pass" if t["durable"] else "FAIL")
    return "\n".join(lines) + "\n"


def fake_setup(out: Path) -> Path:
    """The synthetic harness of the tests, slowed down enough to be hit by crashes."""
    sys.path.insert(0, str(ROOT / "tests"))
    from conftest import FakeResearch

    class Env:
        @staticmethod
        def setenv(name: str, value: str) -> None:
            os.environ[name] = value

    items = [
        {
            "item_id": f"q{i}",
            "benchmark": "fake_judged" if i % 4 == 0 else "fake_exact",
            "reference": "B",
            "fake": {"answer": "B" if i % 3 else "D", "sleep": 3},
        }
        for i in range(1, 11)
    ]
    research = FakeResearch(out / "harness", Env)  # type: ignore[arg-type]
    research.write(items)
    os.environ |= {"FAKE_LOAD_SECONDS": "2", "FAKE_JUDGE_SECONDS": "4"}
    data = out / "data"
    data.mkdir()
    raw = json.dumps(
        {
            "format": "relayflow-bench-items/1",
            "items": [{k: i[k] for k in ("item_id", "benchmark")} for i in items],
        }
    ).encode()
    (data / "items.json").write_bytes(raw)
    os.environ["RELAYFLOW_BENCH_DATA_DIR"] = str(data)
    spec = {
        "name": "research-crash-fake",
        "items": {"file": "items.json", "sha256": hashlib.sha256(raw).hexdigest()},
        "models": [{"key": "fake-model", "resource": "gpu0"}],
        "backend": {"name": "research", "options": {"port": 18193}},
        "scorer": {"name": "research", "options": {"port": 18193, "gpu_resource": "gpu0"}},
        "generation": {"timeout_seconds": 60, "backoff_base_seconds": 1, "backoff_max_seconds": 5},
    }
    path = data / "spec.json"
    path.write_text(json.dumps(spec))
    return path


def main() -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawTextHelpFormatter)
    ap.add_argument("--server-url", default=os.environ.get("RELAYFLOW_CRASHTEST_SERVER_URL"))
    ap.add_argument("--spec", type=Path, help="benchmark spec with the research backend")
    ap.add_argument("--fake", action="store_true", help="synthetic harness, no GPU")
    ap.add_argument("--out", type=Path, required=True, help="new directory, outside git")
    ap.add_argument("--limit", type=int, help="only the first N questions")
    ap.add_argument("--seeds", type=int, nargs="+", default=[1, 2, 3])
    ap.add_argument("--crashes", type=int, default=5, help="per trial, before the scoring crash")
    ap.add_argument("--no-scoring-crash", action="store_true")
    ap.add_argument("--interval", type=float, nargs=2, help="seconds between crashes")
    ap.add_argument("--scoring-delay", type=float, nargs=2, help="seconds into the score step")
    ap.add_argument("--downtime", type=float, nargs=2, default=[0.5, 4.0])
    ap.add_argument("--timeout", type=float, default=4 * 3600, help="per trial, seconds")
    args = ap.parse_args()
    if sys.platform != "linux":
        raise SystemExit("needs Linux (/proc, process groups)")
    if not args.server_url:
        raise SystemExit("--server-url is required")
    if args.fake == bool(args.spec):
        raise SystemExit("give either --spec or --fake")
    args.interval = args.interval or ([4.0, 10.0] if args.fake else [90.0, 330.0])
    args.scoring_delay = args.scoring_delay or ([1.0, 3.0] if args.fake else [5.0, 60.0])
    args.out = args.out.resolve()
    args.out.mkdir(parents=True)  # must be new

    source = fake_setup(args.out) if args.fake else args.spec
    spec = json.loads(source.read_text(encoding="utf-8"))
    if spec.get("backend", {}).get("name") != "research":
        raise SystemExit("the spec does not use the research backend")
    if args.limit:
        spec["items"]["limit"] = args.limit
    spec_file = args.out / "spec.json"
    spec_file.write_text(json.dumps(spec), encoding="utf-8")

    stamp = time.strftime("%Y%m%dt%H%M%S", time.gmtime())
    log(f"databases: relayflow_crash_{stamp}_*")  # known even if no report gets written
    report: dict[str, Any] = {
        "date": time.strftime("%Y-%m-%d", time.gmtime()),
        "stamp": stamp,
        "fake": args.fake,
        "environment": {
            "platform": f"{platform.system()} {platform.release()}",
            "python": platform.python_version(),
        },
        "settings": {
            "crashes": args.crashes,
            "interval": args.interval,
            "scoring_delay": args.scoring_delay,
            "downtime": args.downtime,
        },
        "trials": [],
    }

    def save() -> None:
        (args.out / "report.json").write_text(json.dumps(report, indent=1, default=str))
        (args.out / "summary.md").write_text(summary(report))

    base = run_trial("baseline", None, args, spec_file, args.out, stamp)
    base["durable"] = durable(base)
    report["baseline"] = base
    save()
    log(f"[baseline] {base['status']} in {base['elapsed_seconds']} s, durable={base['durable']}")
    for seed in args.seeds:
        t = run_trial(f"seed{seed}", seed, args, spec_file, args.out, stamp)
        t["vs_baseline"] = compare(t, base)
        t["durable"] = durable(t)
        report["trials"].append(t)
        save()  # after every trial: a later problem must not lose this one
        log(f"[seed{seed}] {t['status']} in {t['elapsed_seconds']} s, {t['vs_baseline']}")
    print(summary(report))
    wanted = args.crashes + (0 if args.no_scoring_crash else 1)
    short = [t["seed"] for t in report["trials"] if len(t["crashes"]) < wanted]
    if short:
        log(f"seeds {short}: the run ended before {wanted} crashes were injected")
    ok = base["durable"] and all(t["durable"] for t in report["trials"]) and not short
    log("OK" if ok else "FAILED")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
