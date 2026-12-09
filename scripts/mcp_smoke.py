"""End-to-end check of the benchmark MCP server, the way Claude Code runs it.

    uv run python scripts/mcp_smoke.py

Chain under test (all real, nothing mocked):
  MCP client --stdio--> `uv --directory <repo> run python -m relayflow.bench.mcp_server`
  --HTTP--> RelayFlow API (uvicorn, 127.0.0.1:8011) --> PostgreSQL <-- scheduler,
  gpu0 worker and scoring worker (local processes, fake model servers).

Uses only the synthetic fixtures in benchmarks/fake/ and its own database
(relayflow_mcp_smoke on the Compose PostgreSQL at 127.0.0.1:5433, recreated each time), so
the demo database is never touched. Logs: crash-runs/mcp-smoke-<time>/ (gitignored).
Exits 0 only if every check passes.
"""

from __future__ import annotations

import json
import os
import signal
import subprocess
import sys
import time
import urllib.request
from pathlib import Path
from typing import Any

import anyio
from mcp.client import Client
from mcp.client.stdio import StdioServerParameters
from sqlalchemy import create_engine, text

ROOT = Path(__file__).resolve().parents[1]
FAKE = ROOT / "benchmarks" / "fake"
SERVER = "postgresql+psycopg://relayflow:relayflow@127.0.0.1:5433"
DB_NAME = "relayflow_mcp_smoke"
API_PORT = 8011
API_URL = f"http://127.0.0.1:{API_PORT}"

checks: list[tuple[str, bool, str]] = []


def check(name: str, ok: bool, detail: Any = "") -> None:
    checks.append((name, ok, str(detail)))
    print(f"[{'PASS' if ok else 'FAIL'}] {name}  {detail}", flush=True)


def recreate_database() -> str:
    admin = create_engine(f"{SERVER}/postgres", isolation_level="AUTOCOMMIT")
    with admin.connect() as conn:
        conn.execute(text(f'DROP DATABASE IF EXISTS "{DB_NAME}" WITH (FORCE)'))
        conn.execute(text(f'CREATE DATABASE "{DB_NAME}"'))
    admin.dispose()
    return f"{SERVER}/{DB_NAME}"


def start(
    name: str, argv: list[str], env: dict[str, str], log_dir: Path
) -> subprocess.Popen[bytes]:
    flags = subprocess.CREATE_NEW_PROCESS_GROUP if sys.platform == "win32" else 0
    # The child inherits its own handle to the log; the parent's copy is closed here.
    with (log_dir / f"{name}.log").open("wb") as log:
        return subprocess.Popen(
            [sys.executable, *argv],
            env=env,
            stdout=log,
            stderr=subprocess.STDOUT,
            creationflags=flags,
            start_new_session=sys.platform != "win32",
        )


def stop(proc: subprocess.Popen[bytes]) -> None:
    if proc.poll() is not None:
        return
    proc.send_signal(signal.CTRL_BREAK_EVENT if sys.platform == "win32" else signal.SIGTERM)
    try:
        proc.wait(timeout=60)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait()


def wait_for_api(timeout: float = 60) -> None:
    deadline = time.monotonic() + timeout
    while True:
        try:
            with urllib.request.urlopen(f"{API_URL}/api/bench/runs", timeout=2) as r:
                if r.status == 200:
                    return
        except OSError:
            pass
        if time.monotonic() > deadline:
            raise RuntimeError(f"API did not come up on {API_URL}")
        time.sleep(0.5)


async def session_checks() -> None:
    params = StdioServerParameters(
        command="uv",
        args=["--directory", str(ROOT), "run", "python", "-m", "relayflow.bench.mcp_server"],
        env=dict(os.environ) | {"RELAYFLOW_API_URL": API_URL},
    )
    async with Client(params) as client:

        async def call(tool: str, args: dict[str, Any]) -> tuple[bool, Any]:
            result = await client.call_tool(tool, args)
            if result.is_error:
                return False, result.content[0].text  # type: ignore[union-attr]
            content = result.structured_content or {}
            return True, content["result"] if set(content) == {"result"} else content

        tools = sorted(t.name for t in (await client.list_tools()).tools)
        check(
            "stdio: server lists the four tools",
            tools == ["cancel_run", "list_runs", "run_status", "start_run"],
            tools,
        )

        # start_run: a new run, then the same arguments again.
        ok, first = await call("start_run", {"question_set": "fake-10", "models": ["fake-small"]})
        check("start_run creates a run", ok and first.get("created") is True, first)
        ok, again = await call("start_run", {"question_set": "fake-10", "models": ["fake-small"]})
        check(
            "start_run with the same arguments returns the same run",
            ok and again.get("created") is False and again.get("run_id") == first.get("run_id"),
            again,
        )
        ok, bad = await call("start_run", {"question_set": "no-such-set"})
        check("start_run with an unknown question set is a tool error", not ok, bad)
        run_a = first["run_id"]

        # run_status until run A finishes.
        status: dict[str, Any] = {}
        deadline = time.monotonic() + 180
        while time.monotonic() < deadline:
            ok, status = await call("run_status", {"run_id": run_a})
            if not ok or status["status"] in ("succeeded", "failed", "cancelled"):
                break
            await anyio.sleep(1)
        models = {m["model"]: m for m in status.get("models", [])}
        small = models.get("fake-small", {})
        check(
            "run_status: run A succeeded with 10/10 results",
            status.get("status") == "succeeded" and small.get("results_stored") == 10,
            {k: status.get(k) for k in ("status",)}
            | {"fake-small": {k: small.get(k) for k in ("done", "failed", "results_stored")}},
        )

        # list_runs shows it.
        ok, runs = await call("list_runs", {"limit": 5})
        ids = [r.get("run_id") or r.get("id") for r in runs] if ok else []
        check("list_runs includes run A", ok and run_a in ids, f"{len(ids)} run(s)")

        # cancel_run refuses a finished run.
        ok, msg = await call("cancel_run", {"run_id": run_a})
        check("cancel_run refuses a finished run and changes nothing", not ok, msg)

        # cancel_run on a run in flight.
        ok, second = await call("start_run", {"question_set": "fake-10", "models": ["fake-large"]})
        check("start_run creates run B (fake-large)", ok and second.get("created") is True, second)
        run_b = second["run_id"]
        deadline = time.monotonic() + 120
        while time.monotonic() < deadline:
            ok, st = await call("run_status", {"run_id": run_b})
            if ok and sum(m["results_stored"] for m in st["models"]) >= 1:
                break
            await anyio.sleep(0.3)
        ok, cancelled = await call("cancel_run", {"run_id": run_b})
        check(
            "cancel_run on run B mid-run",
            ok and cancelled.get("status") in ("cancelling", "cancelled"),
            cancelled,
        )
        deadline = time.monotonic() + 120
        while time.monotonic() < deadline:
            ok, st = await call("run_status", {"run_id": run_b})
            if ok and st["status"] == "cancelled":
                break
            await anyio.sleep(0.5)
        large = {m["model"]: m for m in st["models"]}.get("fake-large", {})
        check(
            "run B ends cancelled, kept results, not all 10 stored",
            st["status"] == "cancelled" and 1 <= large.get("results_stored", 0) < 10,
            {"status": st["status"], "results_stored": large.get("results_stored")},
        )
        ok, again_b = await call("start_run", {"question_set": "fake-10", "models": ["fake-large"]})
        check(
            "start_run again after cancel returns the cancelled run (not a new one)",
            ok and again_b.get("created") is False and again_b.get("run_id") == run_b,
            again_b,
        )


def main() -> int:
    stamp = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
    log_dir = ROOT / "crash-runs" / f"mcp-smoke-{stamp}"
    log_dir.mkdir(parents=True)
    db_url = recreate_database()
    env = dict(os.environ) | {
        "RELAYFLOW_DATABASE_URL": db_url,
        "RELAYFLOW_BENCH_SPEC_DIR": str(FAKE),
        "RELAYFLOW_BENCH_DATA_DIR": str(FAKE),
        "RELAYFLOW_BENCH_FAKE_DIR": str(log_dir / "fake-gpu"),
        "PYTHONUNBUFFERED": "1",
    }
    subprocess.run([sys.executable, "-m", "relayflow.migrate"], env=env, check=True)
    procs = [
        start(
            "api",
            [
                "-m",
                "uvicorn",
                "--factory",
                "relayflow.api.app:create_app",
                "--host",
                "127.0.0.1",
                "--port",
                str(API_PORT),
            ],
            env,
            log_dir,
        ),
        start("scheduler", ["-m", "relayflow.scheduler"], env, log_dir),
        start(
            "gpu0-worker",
            ["-m", "relayflow.worker"],
            env
            | {
                "RELAYFLOW_WORKER_NAME": "gpu0-worker",
                "RELAYFLOW_WORKER_RESOURCES": "gpu0",
                "RELAYFLOW_WORKER_TASK_TYPES": "bench.generate",
                "RELAYFLOW_WORKER_CONCURRENCY": "1",
            },
            log_dir,
        ),
        start(
            "scoring-worker",
            ["-m", "relayflow.worker"],
            env
            | {
                "RELAYFLOW_WORKER_NAME": "scoring-worker",
                "RELAYFLOW_WORKER_RESOURCES": "scoring",
                "RELAYFLOW_WORKER_TASK_TYPES": "bench.score",
                "RELAYFLOW_WORKER_CONCURRENCY": "1",
            },
            log_dir,
        ),
    ]
    try:
        wait_for_api()
        anyio.run(session_checks)
    except Exception as exc:  # report, then clean up
        check("smoke test ran to the end", False, repr(exc))
    finally:
        for proc in reversed(procs):
            stop(proc)

    from relayflow.testing import check_invariants

    engine = create_engine(db_url)
    problems = check_invariants(engine)
    engine.dispose()
    check("database invariants hold", not problems, problems or "none violated")

    failed = [c for c in checks if not c[1]]
    print(f"\n{len(checks) - len(failed)}/{len(checks)} checks passed; logs in {log_dir}")
    (log_dir / "checks.json").write_text(json.dumps(checks, indent=1), encoding="utf-8")
    return 1 if failed else 0


if __name__ == "__main__":
    sys.exit(main())
