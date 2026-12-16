"""A benchmark run with the "research" backend and scorer, end to end: real PostgreSQL, an
in-process worker holding gpu0 and scoring, the bridge as a real subprocess, and the
synthetic harness in tests/fixtures/fake_research (no GPU, no research code)."""

from __future__ import annotations

import hashlib
import json
import threading
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import Engine, text

import relayflow.bench.research  # noqa: F401  (registers backend and scorer "research")
from conftest import FakeResearch
from relayflow.bench import backends
from relayflow.bench.spec import submit_benchmark
from relayflow.config import Settings, get_settings
from relayflow.scheduler.main import Scheduler
from relayflow.testing import check_invariants, run_status, wait_for
from relayflow.worker.main import Worker

pytestmark = pytest.mark.slow

ITEMS: list[dict[str, Any]] = [
    {"item_id": "q1", "benchmark": "fake_exact", "reference": "B", "fake": {"answer": "B"}},
    {"item_id": "q2", "benchmark": "fake_exact", "reference": "C", "fake": {"answer": "D"}},
    {
        "item_id": "q3",
        "benchmark": "fake_judged",
        "reference": "Paris",
        "fake": {"answer": "Paris"},
    },
    {"item_id": "q4", "benchmark": "fake_exact", "reference": "A", "fake": {"infra": True}},
]


def relayflow_items(tmp: Path) -> dict[str, str]:
    """The RelayFlow items file: ids and benchmarks only; the questions stay in the harness."""
    doc = {
        "format": "relayflow-bench-items/1",
        "items": [{"item_id": i["item_id"], "benchmark": i["benchmark"]} for i in ITEMS],
    }
    raw = json.dumps(doc).encode()
    (tmp / "selection.json").write_bytes(raw)
    return {"file": "selection.json", "sha256": hashlib.sha256(raw).hexdigest()}


def test_research_run_end_to_end(
    engine: Engine,
    settings: Settings,
    fake_research: FakeResearch,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    fake_research.write(ITEMS)
    data = tmp_path / "data"
    data.mkdir()
    monkeypatch.setenv("RELAYFLOW_BENCH_DATA_DIR", str(data))
    monkeypatch.setenv("RELAYFLOW_WORKER_RESOURCES", "gpu0,scoring")
    get_settings.cache_clear()
    spec = {
        "name": "research-fake",
        "items": relayflow_items(data),
        "models": [{"key": "fake-model", "resource": "gpu0"}],
        "backend": {
            "name": "research",
            "options": {
                "port": 18192,
                "expected": {"items_sha256": fake_research.sha("items.jsonl")},
            },
        },
        "scorer": {"name": "research", "options": {"port": 18192, "gpu_resource": "gpu0"}},
        "generation": {"timeout_seconds": 60, "backoff_base_seconds": 0.2},
    }
    run_id = submit_benchmark(engine, spec, data_base=data).run_id
    worker = Worker(
        settings.model_copy(
            update={
                "worker_name": "gpu-and-scoring",
                "worker_resources": "gpu0,scoring",
                "worker_concurrency": 1,
                "bench_data_dir": str(data),
            }
        ),
        engine,
    )
    scheduler = Scheduler(settings, engine)
    threads = [threading.Thread(target=x.run, daemon=True) for x in (worker, scheduler)]
    for t in threads:
        t.start()
    try:
        wait_for(
            lambda: run_status(engine, run_id) in ("succeeded", "failed", "cancelled"),
            timeout=90,
        )
    finally:
        worker.request_stop()
        scheduler.request_stop()
        for t in threads:
            t.join(timeout=30)
        backends.shutdown_all()

    assert run_status(engine, run_id) == "succeeded"
    with engine.connect() as conn:
        results = {
            r.item_id: r.raw
            for r in conn.execute(
                text("SELECT item_id, raw FROM bench_results WHERE run_id = :r"), {"r": run_id}
            )
        }
        scores = {
            r.item_id: (r.status, r.correct, r.detail)
            for r in conn.execute(
                text("SELECT item_id, status, correct, detail FROM bench_scores WHERE run_id = :r"),
                {"r": run_id},
            )
        }
        loads = conn.execute(
            text("SELECT data FROM events WHERE run_id = :r AND kind = 'model_loaded'"),
            {"r": run_id},
        ).scalars()
        load = next(iter(loads))
    assert set(results) == {"q1", "q2", "q3", "q4"}
    assert results["q4"]["status"] == "INFRASTRUCTURE_FAILURE"  # stored, as the paper does
    assert {i: s[1] for i, s in scores.items()} == {
        "q1": True,
        "q2": False,
        "q3": True,
        "q4": False,
    }
    assert scores["q3"][2]["judge_saw_free_gpu"]
    assert load["research"]["items_sha256"] == fake_research.sha("items.jsonl")
    assert load["server"]["layers"] == "4/4"
    assert not (fake_research.root / "gpu_in_use").exists()  # nothing left on the "GPU"
    assert check_invariants(engine) == []
