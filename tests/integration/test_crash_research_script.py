"""scripts/crash_test_research.py in its fake mode: no Docker, no GPU, an existing PostgreSQL."""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

import pytest
from sqlalchemy import create_engine, text

SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "crash_test_research.py"


@pytest.mark.slow
@pytest.mark.skipif(sys.platform != "linux", reason="needs /proc and process groups")
def test_orphaned_model_server_is_replaced_and_the_run_completes(
    _migrated: str, tmp_path: Path
) -> None:
    server = _migrated.rpartition("/")[0]
    out = tmp_path / "crash"
    # Seed 13 starts with kill_worker_and_bridge: llama-server survives as an orphan.
    args = ["--fake", "--limit", "3", "--seeds", "13", "--crashes", "1", "--no-scoring-crash"]
    done = subprocess.run(
        [sys.executable, str(SCRIPT), "--server-url", server, "--out", str(out), *args],
        capture_output=True,
        text=True,
        timeout=110,
    )
    admin = create_engine(f"{server}/postgres", isolation_level="AUTOCOMMIT")
    try:
        assert done.returncode == 0, done.stdout[-3000:] + done.stderr[-3000:]
        (trial,) = json.loads((out / "report.json").read_text())["trials"]
        (crash,) = trial["crashes"]
        assert crash["kind"] == "kill_worker_and_bridge" and crash["survivors"] == 1
        assert trial["orphans_reaped"] == 1
        assert trial["results"] == trial["distinct_results"] == trial["scores"] == 3
        assert trial["processes_left_running"] == 0
        assert not trial["attempts_failed_other"]  # the orphan never blocked a load
        assert "q1" not in (out / "summary.md").read_text()  # aggregates only
    finally:
        with admin.connect() as conn:
            for name in conn.execute(
                text("SELECT datname FROM pg_database WHERE datname LIKE :p"),
                {"p": f"relayflow_crash_{_stamp(out)}_%"},
            ).scalars():
                conn.execute(text(f'DROP DATABASE "{name}" WITH (FORCE)'))
        admin.dispose()


def _stamp(out: Path) -> str:
    return json.loads((out / "report.json").read_text())["stamp"]
