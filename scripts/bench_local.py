"""Run a benchmark locally with real processes: scheduler, one GPU worker, one scoring worker.

    uv run python scripts/bench_local.py [--spec benchmarks/fake/fake-10.json] [--gpu-slots 1]

Uses its own database (relayflow_bench_local on the Compose PostgreSQL, recreated each run;
the demo and test databases are never touched). Process logs go to crash-runs/local-<time>/
(gitignored). Exits 0 only if the run succeeded, every (model, item) has exactly one stored
result and one score, and every database invariant holds.
"""

from __future__ import annotations

import argparse
import json
import os
import signal
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

from sqlalchemy import create_engine, text

ROOT = Path(__file__).resolve().parents[1]
SERVER = "postgresql+psycopg://relayflow:relayflow@127.0.0.1:5433"
DB_NAME = "relayflow_bench_local"


def recreate_database() -> str:
    admin = create_engine(f"{SERVER}/postgres", isolation_level="AUTOCOMMIT")
    with admin.connect() as conn:
        conn.execute(text(f'DROP DATABASE IF EXISTS "{DB_NAME}" WITH (FORCE)'))
        conn.execute(text(f'CREATE DATABASE "{DB_NAME}"'))
    admin.dispose()
    return f"{SERVER}/{DB_NAME}"


def start(
    name: str, module: str, env: dict[str, str], log_dir: Path
) -> tuple[subprocess.Popen[bytes], Any]:
    log = (log_dir / f"{name}.log").open("wb")
    flags = subprocess.CREATE_NEW_PROCESS_GROUP if sys.platform == "win32" else 0
    proc = subprocess.Popen(
        [sys.executable, "-m", module],
        env=env,
        stdout=log,
        stderr=subprocess.STDOUT,
        creationflags=flags,
        start_new_session=sys.platform != "win32",
    )
    return proc, log


def stop(proc: subprocess.Popen[bytes]) -> int | None:
    if proc.poll() is not None:
        return proc.returncode
    proc.send_signal(signal.CTRL_BREAK_EVENT if sys.platform == "win32" else signal.SIGTERM)
    try:
        return proc.wait(timeout=60)
    except subprocess.TimeoutExpired:
        proc.kill()
        return proc.wait()


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--spec", type=Path, default=ROOT / "benchmarks/fake/fake-10.json")
    parser.add_argument("--gpu-slots", type=int, default=1, help="jobs at once on gpu0")
    parser.add_argument("--timeout", type=float, default=900)
    args = parser.parse_args()
    spec = json.loads(args.spec.read_text(encoding="utf-8"))

    stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
    log_dir = ROOT / "crash-runs" / f"local-{stamp}"
    log_dir.mkdir(parents=True)
    db_url = recreate_database()
    base_env = dict(os.environ) | {
        "RELAYFLOW_DATABASE_URL": db_url,
        "RELAYFLOW_BENCH_DATA_DIR": str(args.spec.parent.resolve()),
        "RELAYFLOW_BENCH_FAKE_DIR": str(log_dir / "fake-gpu"),
        "PYTHONUNBUFFERED": "1",
    }
    subprocess.run([sys.executable, "-m", "relayflow.migrate"], env=base_env, check=True)

    procs = [
        start("scheduler", "relayflow.scheduler", base_env, log_dir),
        start(
            "gpu0-worker",
            "relayflow.worker",
            base_env
            | {
                "RELAYFLOW_WORKER_NAME": "gpu0-worker",
                "RELAYFLOW_WORKER_RESOURCES": "gpu0",
                "RELAYFLOW_WORKER_TASK_TYPES": "bench.generate",
                "RELAYFLOW_WORKER_CONCURRENCY": str(args.gpu_slots),
                "RELAYFLOW_WORKER_GROUP_HOLD_SECONDS": "60",
            },
            log_dir,
        ),
        start(
            "scoring-worker",
            "relayflow.worker",
            base_env
            | {
                "RELAYFLOW_WORKER_NAME": "scoring-worker",
                "RELAYFLOW_WORKER_RESOURCES": spec.get("scorer", {}).get("resource", "scoring"),
                "RELAYFLOW_WORKER_TASK_TYPES": "bench.score",
                "RELAYFLOW_WORKER_CONCURRENCY": "1",
            },
            log_dir,
        ),
    ]
    t0 = time.monotonic()
    out = subprocess.run(
        [sys.executable, "-m", "relayflow.bench", "submit", str(args.spec)],
        env=base_env,
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    run_id = json.loads(out)["run_id"]
    print(f"run {run_id}; logs in {log_dir}")

    from relayflow.bench.status import bench_status
    from relayflow.db import make_engine
    from relayflow.testing import check_invariants

    engine = make_engine(db_url, pool_size=2)
    status: dict[str, Any] = {}
    try:
        while time.monotonic() - t0 < args.timeout:
            status = bench_status(engine, run_id)
            line = "  ".join(
                f"{m['model']} {m['done']}/{m['total']} (failed {m['failed']})"
                for m in status["models"]
            )
            print(f"{time.monotonic() - t0:7.1f}s  {status['status']:<9} {line}", flush=True)
            if status["status"] in ("succeeded", "failed", "cancelled"):
                break
            time.sleep(2)
        elapsed = time.monotonic() - t0
    finally:
        codes = [stop(p) for p, _ in procs]
        for _, log in procs:
            log.close()

    with engine.connect() as conn:
        counts = (
            conn.execute(
                text(
                    "SELECT (SELECT count(*) FROM bench_results WHERE run_id = :r) AS results, "
                    "(SELECT count(DISTINCT (model, item_id)) FROM bench_results WHERE run_id = :r) "
                    "AS distinct_results, "
                    "(SELECT count(*) FROM bench_scores WHERE run_id = :r) AS scores, "
                    "(SELECT count(*) FROM events WHERE run_id = :r AND kind = 'model_loaded') "
                    "AS model_loads, "
                    "(SELECT count(*) FROM attempts WHERE run_id = :r) AS attempts"
                ),
                {"r": run_id},
            )
            .mappings()
            .one()
        )
        by_status = dict(
            conn.execute(
                text("SELECT status, count(*) FROM bench_scores WHERE run_id = :r GROUP BY status"),
                {"r": run_id},
            ).all()
        )
    problems = check_invariants(engine)
    engine.dispose()
    expected = sum(m["total"] for m in status["models"])
    report = {
        "run_id": run_id,
        "status": status.get("status"),
        "elapsed_seconds": round(elapsed, 1),
        "generation_steps": expected,
        **dict(counts),
        "scores_by_status": by_status,
        "invariant_problems": problems,
        "process_exit_codes": dict(
            zip(["scheduler", "gpu0-worker", "scoring-worker"], codes, strict=True)
        ),
    }
    (log_dir / "report.json").write_text(json.dumps(report, indent=1), encoding="utf-8")
    print(json.dumps(report, indent=1))
    ok = (
        status.get("status") == "succeeded"
        and counts["results"] == counts["distinct_results"] == counts["scores"] == expected
        and not problems
    )
    print("OK" if ok else "FAILED")
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
