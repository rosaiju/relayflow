"""scripts/crash_test_research.py in its fake mode: no Docker, no GPU, an existing PostgreSQL."""

from __future__ import annotations

import json
import re
import subprocess
import sys
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest
from sqlalchemy import Connection, create_engine, text

SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "crash_test_research.py"

pytestmark = [
    pytest.mark.slow,
    pytest.mark.skipif(sys.platform != "linux", reason="needs /proc and process groups"),
]

Run = Callable[..., subprocess.CompletedProcess[str]]


def trial_databases(conn: Connection, output: str) -> list[str]:
    """The databases of the script run that printed `output`, and no others."""
    match = re.search(r"^databases: (relayflow_crash_\w+_)\*$", output, re.MULTILINE)
    if match is None:  # it stopped before it could create any
        return []
    names = conn.execute(text("SELECT datname FROM pg_database")).scalars()
    return [n for n in names if n.startswith(match[1])]


@pytest.fixture
def admin(_migrated: str) -> Iterator[Connection]:
    engine = create_engine(f"{_migrated.rpartition('/')[0]}/postgres", isolation_level="AUTOCOMMIT")
    with engine.connect() as conn:
        yield conn
    engine.dispose()


@pytest.fixture
def run_script(_migrated: str, admin: Connection, tmp_path: Path) -> Iterator[Run]:
    """Runs the script and drops its databases afterwards. The cleanup is fixture teardown and
    needs only the script's output, so it cannot replace the failure of a test."""
    log = tmp_path / "script.log"

    def run(*args: str) -> subprocess.CompletedProcess[str]:
        command = [sys.executable, str(SCRIPT), "--server-url", _migrated.rpartition("/")[0]]
        with log.open("w") as f:  # a file, so that the output also survives a timeout
            done = subprocess.run([*command, *args], stdout=f, stderr=f, timeout=110)
        return subprocess.CompletedProcess(done.args, done.returncode, log.read_text())

    yield run
    if log.exists():
        for name in trial_databases(admin, log.read_text()):
            admin.execute(text(f'DROP DATABASE "{name}" WITH (FORCE)'))


def test_orphaned_model_server_is_replaced_and_the_run_completes(
    run_script: Run, admin: Connection, tmp_path: Path
) -> None:
    out = tmp_path / "crash"
    # Seed 1 starts with kill_worker_and_bridge: llama-server survives as an orphan.
    args = ["--fake", "--limit", "3", "--seeds", "1", "--crashes", "1", "--no-scoring-crash"]
    done = run_script("--out", str(out), *args)
    assert done.returncode == 0, done.stdout[-6000:]
    assert len(trial_databases(admin, done.stdout)) == 2  # one per trial, both cleaned up
    (trial,) = json.loads((out / "report.json").read_text())["trials"]
    (crash,) = trial["crashes"]
    assert crash["kind"] == "kill_worker_and_bridge" and crash["survivors"] == 1
    assert trial["orphans_reaped"] == 1
    assert trial["results"] == trial["distinct_results"] == trial["scores"] == 3
    assert trial["processes_left_running"] == 0
    assert not trial["attempts_failed_other"]  # the orphan never blocked a load
    assert "q1" not in (out / "summary.md").read_text()  # aggregates only


def test_databases_are_found_when_the_script_fails_before_its_report(
    run_script: Run, admin: Connection, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The cleanup used to read report.json: without one it raised FileNotFoundError, which hid
    the script's own error, and it left the database behind."""
    monkeypatch.setenv("RELAYFLOW_LEASE_SECONDS", "invalid")  # the migration refuses to start
    out = tmp_path / "crash"
    done = run_script("--out", str(out), "--fake")
    assert done.returncode != 0
    assert "lease_seconds" in done.stdout.lower()  # the original error is what we see
    assert not (out / "report.json").exists()
    assert len(trial_databases(admin, done.stdout)) == 1
    assert trial_databases(admin, "no database line") == []
