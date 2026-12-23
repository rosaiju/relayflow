"""Shared fixtures. Integration tests use a real PostgreSQL database (never SQLite)."""

from __future__ import annotations

import hashlib
import json
import os
import sys
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import Engine, create_engine, text

from relayflow.config import Settings
from relayflow.db import make_engine
from relayflow.migrate import seed, upgrade

DEFAULT_TEST_DB = "postgresql+psycopg://relayflow:relayflow@127.0.0.1:5433/relayflow_test"
TABLES = "events, attempts, tasks, runs, workers, workflow_definitions"


@pytest.fixture(scope="session")
def db_url() -> str:
    return os.environ.get("RELAYFLOW_TEST_DATABASE_URL", DEFAULT_TEST_DB)


@pytest.fixture(scope="session")
def _migrated(db_url: str) -> str:
    base, _, name = db_url.rpartition("/")
    admin = create_engine(f"{base}/postgres", isolation_level="AUTOCOMMIT")
    try:
        with admin.connect() as conn:
            exists = conn.execute(
                text("SELECT 1 FROM pg_database WHERE datname = :n"), {"n": name}
            ).first()
            if not exists:
                conn.execute(text(f'CREATE DATABASE "{name}"'))
    except Exception as exc:  # pragma: no cover - environment problem, not a test failure
        pytest.skip(f"PostgreSQL not reachable at {base}: {exc}")
    finally:
        admin.dispose()
    upgrade(db_url)
    return db_url


@pytest.fixture
def engine(_migrated: str) -> Iterator[Engine]:
    eng = make_engine(_migrated, pool_size=10)
    with eng.begin() as conn:
        conn.execute(text(f"TRUNCATE {TABLES} RESTART IDENTITY CASCADE"))
    seed(eng)
    yield eng
    eng.dispose()


@pytest.fixture
def settings(db_url: str) -> Settings:
    return Settings(
        database_url=db_url,
        lease_seconds=2,
        heartbeat_seconds=0.5,
        poll_interval_seconds=0.1,
        scheduler_interval_seconds=0.2,
        timeout_grace_seconds=1,
        shutdown_grace_seconds=3,
    )


@pytest.fixture
def api_client(engine: Engine, settings: Settings):  # type: ignore[no-untyped-def]
    from fastapi.testclient import TestClient

    from relayflow.api.app import create_app

    app = create_app(settings=settings, engine=engine)
    with TestClient(app) as client:
        yield client


def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    """Anything that touches the database is an integration test."""
    for item in items:
        fixtures = getattr(item, "fixturenames", ())
        if {"engine", "api_client", "db_url", "_migrated"} & set(fixtures):
            item.add_marker(pytest.mark.integration)


# ---------------------------------------------------------------- fake research harness

FAKE_RESEARCH_CODE = Path(__file__).resolve().parent / "fixtures" / "fake_research"


class FakeResearch:
    """A data folder for tests/fixtures/fake_research plus the settings pointing at it."""

    def __init__(self, root: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        self.root = root
        self.monkeypatch = monkeypatch
        self.bin = root / "bin"
        self.bin.mkdir(parents=True)
        self.work = root / "work"
        _script(self.bin / "llama-server", 'echo "version: 1 (fake)"')
        _script(
            self.bin / "nvidia-smi",
            'if [ -n "$FAKE_NVSMI_FAIL" ]; then echo "Failed to initialize NVML"; exit 9; fi\n'
            'case "$*" in\n'
            # like the real tool: a running model server is a compute process
            '*compute-apps*) pid=$(cat "$FAKE_RESEARCH_ROOT/server.pid" 2>/dev/null)\n'
            '  [ -n "$pid" ] && grep -q "^State:.[^Z]" "/proc/$pid/status" 2>/dev/null'
            ' && echo "$pid, 100"; exit 0;;\n'
            "*memory.used*) echo 0;;\n"
            '*) echo "Fake GPU, 1.0";;\nesac',
        )
        gguf = root / "model.gguf"
        gguf.write_bytes(b"fake weights")
        template = root / "template.jinja"
        template.write_text("{{ messages }}")
        self.registry = {
            "models": {
                "fake-model": {
                    "status": "ready",
                    "gguf_path": str(gguf),
                    "gguf_size": gguf.stat().st_size,
                    "gguf_sha256": hashlib.sha256(gguf.read_bytes()).hexdigest(),
                    "template_path": str(template),
                    "llama_bin_dir": str(self.bin),
                    "llama_build": "fake-b1",
                    "n_ctx": 1024,
                }
            }
        }
        self.write([])
        monkeypatch.setenv("FAKE_RESEARCH_ROOT", str(root))
        monkeypatch.setenv("PATH", f"{self.bin}{os.pathsep}{os.environ['PATH']}")
        monkeypatch.setenv("RELAYFLOW_RESEARCH_PYTHON", sys.executable)
        monkeypatch.setenv("RELAYFLOW_RESEARCH_CODE_DIR", str(FAKE_RESEARCH_CODE))
        monkeypatch.setenv("RELAYFLOW_RESEARCH_WORK_DIR", str(self.work))

    def write(self, items: list[dict[str, Any]]) -> None:
        (self.root / "items.jsonl").write_text("".join(json.dumps(i) + "\n" for i in items))
        (self.root / "subset.json").write_text(
            json.dumps({"item_ids": [i["item_id"] for i in items]})
        )
        (self.root / "registry.json").write_text(json.dumps(self.registry))

    def sha(self, name: str) -> str:
        return hashlib.sha256((self.root / name).read_bytes()).hexdigest()


def _script(path: Path, body: str) -> None:
    path.write_text(f"#!/bin/sh\n{body}\n")
    path.chmod(0o755)


@pytest.fixture
def fake_research(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[FakeResearch]:
    from relayflow.config import get_settings

    if sys.platform == "win32":
        pytest.skip("the research backend runs on the (Linux) GPU host only")
    research = FakeResearch(tmp_path / "research", monkeypatch)
    get_settings.cache_clear()
    yield research
    get_settings.cache_clear()
