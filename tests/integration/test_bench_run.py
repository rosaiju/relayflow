"""Benchmark runs end to end: real PostgreSQL, in-process workers, fake model server processes.

The generation worker holds resource "gpu0" and runs only bench.generate; the scoring
worker holds "scoring" and runs only bench.score (as the locked scoring environment would).
"""

from __future__ import annotations

import copy
import itertools
import json
import threading
import time
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any
from uuid import UUID

import pytest
from fastapi.testclient import TestClient
from sqlalchemy import Engine, text
from sqlalchemy.exc import DBAPIError, IntegrityError

from relayflow.bench import backends, fake_model
from relayflow.bench.backends import ModelOutOfMemory
from relayflow.bench.spec import submit_benchmark
from relayflow.bench.status import bench_status
from relayflow.config import Settings, get_settings
from relayflow.engine import claim_task, retry_run
from relayflow.engine.workers import register_worker
from relayflow.scheduler.main import Scheduler
from relayflow.tasks.registry import TaskContext
from relayflow.testing import check_invariants, run_status, wait_for
from relayflow.worker.main import ResourceBusy, Worker

ROOT = Path(__file__).resolve().parents[2]
FAKE = ROOT / "benchmarks" / "fake"
BASE_SPEC: dict[str, Any] = json.loads((FAKE / "fake-10.json").read_text("utf-8"))


def fast_spec(name: str, **changes: Any) -> dict[str, Any]:
    spec = copy.deepcopy(BASE_SPEC)
    spec["name"] = name
    spec["backend"]["options"] |= {"load_seconds": 0.3, "seconds_per_item": 0.05}
    spec["generation"] = {
        "max_attempts": 3,
        "timeout_seconds": 5,
        "backoff_base_seconds": 0.2,
        "backoff_max_seconds": 0.5,
    }
    spec.update(changes)
    return spec


@pytest.fixture(autouse=True)
def bench_env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Iterator[None]:
    monkeypatch.setenv("RELAYFLOW_BENCH_DATA_DIR", str(FAKE))
    monkeypatch.setenv("RELAYFLOW_BENCH_FAKE_DIR", str(tmp_path / "fake-gpu"))
    get_settings.cache_clear()
    yield
    backends.shutdown_all()
    get_settings.cache_clear()


@contextmanager
def bench_workers(
    settings: Settings, engine: Engine, *, concurrency: int = 1, faults: bool = False
) -> Iterator[list[Worker]]:
    common = {"enable_fault_injection": faults, "worker_group_hold_seconds": 10.0}
    gen = Worker(
        settings.model_copy(
            update=common
            | {
                "worker_name": "gpu-worker",
                "worker_resources": "gpu0",
                "worker_task_types": "bench.generate",
                "worker_concurrency": concurrency,
            }
        ),
        engine,
    )
    scorer = Worker(
        settings.model_copy(
            update=common
            | {
                "worker_name": "score-worker",
                "worker_resources": "scoring",
                "worker_task_types": "bench.score",
            }
        ),
        engine,
    )
    scheduler = Scheduler(settings, engine)
    threads = [threading.Thread(target=x.run, daemon=True) for x in (gen, scorer, scheduler)]
    for t in threads:
        t.start()
    # A worker that cannot start (e.g. its GPU is held elsewhere) must fail the test now,
    # not leave the run waiting until a timeout.
    for w, t in zip((gen, scorer), threads, strict=False):
        wait_for(lambda w=w, t=t: w._resources_held.is_set() or not t.is_alive(), timeout=10)
        assert t.is_alive(), f"{w.name} did not start"
    try:
        yield [gen, scorer]
    finally:
        for w in (gen, scorer):
            w.request_stop()
        scheduler.request_stop()
        for t in threads:
            t.join(timeout=20)


def finished(engine: Engine, run_id: UUID) -> bool:
    return run_status(engine, run_id) in ("succeeded", "failed", "cancelled")


def rows(engine: Engine, sql: str, **params: Any) -> list[dict[str, Any]]:
    with engine.connect() as conn:
        return [dict(r) for r in conn.execute(text(sql), params).mappings()]


def loads(engine: Engine, run_id: UUID) -> list[dict[str, Any]]:
    return rows(
        engine,
        "SELECT data FROM events WHERE run_id = :r AND kind = 'model_loaded' ORDER BY id",
        r=run_id,
    )


def attempt_statuses(engine: Engine, run_id: UUID, model: str, item: str) -> list[str]:
    return [
        r["status"]
        for r in rows(
            engine,
            "SELECT a.status FROM attempts a JOIN tasks t ON t.id = a.task_id "
            "WHERE t.run_id = :r AND t.input->'params'->>'model' = :m "
            "AND t.input->'params'->>'item_id' = :i ORDER BY a.attempt_number",
            r=run_id,
            m=model,
            i=item,
        )
    ]


def test_fake_benchmark_runs_end_to_end(engine: Engine, settings: Settings) -> None:
    run_id = submit_benchmark(engine, fast_spec("e2e"), data_base=FAKE).run_id
    with bench_workers(settings, engine, concurrency=2):
        wait_for(lambda: finished(engine, run_id), timeout=90)
    assert run_status(engine, run_id) == "succeeded"

    results = rows(engine, "SELECT * FROM bench_results WHERE run_id = :r", r=run_id)
    assert len(results) == 20
    assert len({(r["model"], r["item_id"]) for r in results}) == 20
    # Each model was served by exactly one server process: loaded once, never reloaded.
    for model in ("fake-small", "fake-large"):
        pids = {r["raw"]["server_pid"] for r in results if r["model"] == model}
        assert len(pids) == 1, (model, pids)
    assert [e["data"]["model"] for e in loads(engine, run_id)] in (
        ["fake-small", "fake-large"],
        ["fake-large", "fake-small"],
    )
    # Claims were grouped by model: one switch between the two models.
    claimed = rows(
        engine,
        "SELECT t.affinity_group AS g FROM attempts a JOIN tasks t ON t.id = a.task_id "
        "WHERE t.run_id = :r AND t.task_type = 'bench.generate' ORDER BY a.started_at",
        r=run_id,
    )
    switches = sum(1 for a, b in itertools.pairwise(claimed) if a["g"] != b["g"])
    assert switches == 1

    scores = rows(engine, "SELECT * FROM bench_scores WHERE run_id = :r", r=run_id)
    assert len(scores) == 20
    pending = [s for s in scores if s["status"] == "PENDING_SCORING"]
    assert len(pending) == 4 and all(s["correct"] is None for s in pending)  # 2 student x 2
    assert {s["status"] for s in scores} - {"PENDING_SCORING"} <= {"CORRECT", "INCORRECT"}

    status = bench_status(engine, run_id)
    assert [(m["done"], m["remaining"], m["results_stored"]) for m in status["models"]] == [
        (10, 0, 10),
        (10, 0, 10),
    ]
    for m in status["models"]:  # mean of the stored, measured wall times
        walls = [r["wall_seconds"] for r in results if r["model"] == m["model"]]
        assert m["mean_wall_seconds"] == pytest.approx(sum(walls) / len(walls))
    [gpu] = status["resources"]
    assert gpu["resource"] == "gpu0" and gpu["models"] == ["fake-small", "fake-large"]
    assert gpu["worker"] is None  # the workers have stopped
    load_events = loads(engine, run_id)
    assert gpu["last_model_loaded"]["model"] == load_events[-1]["data"]["model"]
    assert (gpu["eta_seconds"], status["eta_seconds"]) == (0.0, 0.0)
    assert gpu["running"] == []
    assert check_invariants(engine) == []


def test_progress_api_before_any_result(engine: Engine, api_client: TestClient) -> None:
    run_id = submit_benchmark(engine, fast_spec("progress"), data_base=FAKE).run_id
    listed = api_client.get("/api/bench/runs").json()
    assert [(r["id"], r["benchmark"], r["steps_total"], r["steps_done"]) for r in listed] == [
        (str(run_id), "progress", 20, 0)
    ]

    body = api_client.get(f"/api/bench/runs/{run_id}").json()
    assert [(m["model"], m["total"], m["remaining"]) for m in body["models"]] == [
        ("fake-small", 10, 10),
        ("fake-large", 10, 10),
    ]
    assert all(m["mean_wall_seconds"] is None for m in body["models"])
    [gpu] = body["resources"]
    assert gpu["worker"] is None and gpu["last_model_loaded"] is None
    assert gpu["eta_seconds"] is None and body["eta_seconds"] is None
    assert gpu["eta_basis"] == "no finished item yet for fake-large, fake-small"

    # A healthy worker listing gpu0 is shown as its holder (with its slots); one that
    # holds only another resource is not.
    register_worker(
        engine,
        worker_id="w-gpu",
        name="gpu-worker",
        hostname="h",
        pid=1,
        concurrency=2,
        resources=["gpu0"],
    )
    register_worker(
        engine,
        worker_id="w-score",
        name="score-worker",
        hostname="h",
        pid=2,
        concurrency=1,
        resources=["scoring"],
    )
    gpu = api_client.get(f"/api/bench/runs/{run_id}").json()["resources"][0]
    assert gpu["worker"] == {"id": "w-gpu", "name": "gpu-worker", "concurrency": 2}

    plain = api_client.post(
        "/api/runs",
        json={"workflow_name": "document-processing", "input": {"title": "t", "text": "x y"}},
    ).json()["run_id"]
    for missing in (plain, str(uuid.uuid4())):
        response = api_client.get(f"/api/bench/runs/{missing}")
        assert response.status_code == 404
        assert response.json()["detail"]["code"] == "run_not_found"


def test_resubmitting_a_benchmark_returns_the_same_run(engine: Engine) -> None:
    first = submit_benchmark(engine, fast_spec("same"), data_base=FAKE)
    again = submit_benchmark(engine, fast_spec("same"), data_base=FAKE)
    assert first.created and not again.created and first.run_id == again.run_id


def test_oom_hang_and_errors_are_retried(engine: Engine, settings: Settings) -> None:
    faults = {
        "oom": {"fake/001": [1]},
        "hang": {"fake/002": [1]},
        "error": {"fake/003": [1, 2]},
    }
    spec = fast_spec("faults", faults=faults)
    run_id = submit_benchmark(engine, spec, allow_fault_injection=True, data_base=FAKE).run_id
    with bench_workers(settings, engine, faults=True):
        wait_for(lambda: finished(engine, run_id), timeout=120)
    assert run_status(engine, run_id) == "succeeded"
    for model in ("fake-small", "fake-large"):
        assert attempt_statuses(engine, run_id, model, "fake/001") == ["failed", "succeeded"]
        assert attempt_statuses(engine, run_id, model, "fake/002") == ["timed_out", "succeeded"]
        assert attempt_statuses(engine, run_id, model, "fake/003") == [
            "failed",
            "failed",
            "succeeded",
        ]
    # One load per model, plus one reload per model after its out-of-memory error.
    assert len(loads(engine, run_id)) == 4
    assert len(rows(engine, "SELECT 1 FROM bench_results WHERE run_id = :r", r=run_id)) == 20
    assert check_invariants(engine) == []


def test_step_failing_every_attempt_does_not_stop_the_run(
    engine: Engine, settings: Settings
) -> None:
    spec = fast_spec("exhausted", faults={"oom": {"fake/005": [1, 2, 3]}})
    run_id = submit_benchmark(engine, spec, allow_fault_injection=True, data_base=FAKE).run_id
    with bench_workers(settings, engine, faults=True):
        wait_for(lambda: finished(engine, run_id), timeout=120)
        assert run_status(engine, run_id) == "failed"
        status = bench_status(engine, run_id)
        # Every other step finished and was stored; scoring waits for the failed ones.
        assert [(m["done"], m["failed"]) for m in status["models"]] == [(9, 1), (9, 1)]
        assert sum(m["results_stored"] for m in status["models"]) == 18
        assert status["score_step"]["status"] == "blocked"
        assert check_invariants(engine) == []

        retry_run(engine, run_id)  # attempt 4 has no injected fault
        wait_for(lambda: finished(engine, run_id), timeout=60)
    assert run_status(engine, run_id) == "succeeded"
    assert attempt_statuses(engine, run_id, "fake-small", "fake/005") == [
        "failed",
        "failed",
        "failed",
        "succeeded",
    ]
    assert len(rows(engine, "SELECT 1 FROM bench_results WHERE run_id = :r", r=run_id)) == 20
    assert len(rows(engine, "SELECT 1 FROM bench_scores WHERE run_id = :r", r=run_id)) == 20
    assert check_invariants(engine) == []


def test_a_second_worker_for_the_same_gpu_is_refused(engine: Engine, settings: Settings) -> None:
    gpu = settings.model_copy(update={"worker_resources": "gpu0"})
    first = Worker(gpu, engine)
    first._acquire_resources(startup=True)
    try:
        with pytest.raises(ResourceBusy):
            Worker(gpu, engine)._acquire_resources(startup=True)
        Worker(settings.model_copy(update={"worker_resources": "gpu1"}), engine)._acquire_resources(
            startup=True
        )  # a different GPU is fine
    finally:
        first._drop_resource_conn()
    again = Worker(gpu, engine)
    again._acquire_resources(startup=True)  # released when the holder lets go
    again._drop_resource_conn()


def test_claims_are_routed_by_resource_and_grouped_by_model(engine: Engine) -> None:
    run_id = submit_benchmark(engine, fast_spec("routing"), data_base=FAKE).run_id
    claim = {"worker_id": "t", "lease_seconds": 30}
    assert claim_task(engine, **claim) is None  # no resources: GPU tasks are not claimable
    assert claim_task(engine, **claim, resources=["gpu1"]) is None
    assert claim_task(engine, **claim, resources=["scoring"]) is None  # score still pending
    first = claim_task(engine, **claim, resources=["gpu0"], prefer_group="fake-large")
    assert first is not None and first.group == "fake-large" and first.resource == "gpu0"
    second = claim_task(engine, **claim, resources=["gpu0"], prefer_group="fake-small")
    assert second is not None and second.group == "fake-small"
    assert first.run_id == second.run_id == run_id


def test_results_are_unique_and_append_only(engine: Engine, settings: Settings) -> None:
    run_id = submit_benchmark(engine, fast_spec("unique"), data_base=FAKE).run_id
    with bench_workers(settings, engine):
        wait_for(lambda: finished(engine, run_id), timeout=90)
    one = rows(engine, "SELECT * FROM bench_results WHERE run_id = :r LIMIT 1", r=run_id)[0]
    with pytest.raises(IntegrityError), engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO bench_results (run_id, model, item_id, task_id, attempt_id, "
                "attempt_number, benchmark, worker_id, content_sha256, wall_seconds, raw) "
                "VALUES (:r, :m, :i, :t, :a, 9, 'x', 'w', :s, 0, '{}')"
            ),
            {
                "r": run_id,
                "m": one["model"],
                "i": one["item_id"],
                "t": uuid.uuid4(),
                "a": uuid.uuid4(),
                "s": "0" * 64,
            },
        )
    with pytest.raises(DBAPIError, match="immutable"), engine.begin() as conn:
        conn.execute(
            text("UPDATE bench_results SET wall_seconds = 0 WHERE run_id = :r"), {"r": run_id}
        )


def _ctx() -> TaskContext:
    return TaskContext(
        run_id=uuid.uuid4(), task_key="t", attempt_number=1, deadline=time.monotonic() + 60
    )


def test_orphaned_model_server_is_reaped_before_loading(monkeypatch: pytest.MonkeyPatch) -> None:
    options = {"load_seconds": 0.2, "gpu_mib": 24000}
    orphan = fake_model.FakeBackend(options, "gpu0")
    orphan.load(_ctx(), "fake-small", {"model_mib": 9000})  # then "the worker is killed"

    host = backends.ModelHost("gpu0")
    with host.use(_ctx(), "fake", options, "fake-large", {"model_mib": 17000}) as backend:
        assert backend.alive()
    assert not orphan.alive()  # stopped by the reap, after proving its identity
    host.shutdown()

    # Without the reap, 9000 + 17000 MiB exceed the 24000 MiB GPU: the load fails like a real one.
    leftover = fake_model.FakeBackend(options, "gpu0")
    leftover.load(_ctx(), "fake-small", {"model_mib": 9000})
    monkeypatch.setattr(fake_model, "reap_orphans", lambda resource: [])
    try:
        with (
            pytest.raises(ModelOutOfMemory),
            backends.ModelHost("gpu0").use(
                _ctx(), "fake", options, "fake-large", {"model_mib": 17000}
            ),
        ):
            pass
    finally:
        leftover.unload()


def test_start_api_records_one_run_per_choice_of_models(engine: Engine, settings: Settings) -> None:
    from relayflow.api.app import create_app

    app_settings = settings.model_copy(
        update={"bench_spec_dir": str(FAKE), "bench_data_dir": str(FAKE)}
    )
    with TestClient(create_app(settings=app_settings, engine=engine)) as client:
        first = client.post("/api/bench/runs", json={"question_set": "fake-10"})
        assert first.status_code == 201
        body = first.json()
        assert (body["benchmark"], body["models"]) == ("fake-10", ["fake-small", "fake-large"])
        # Same as the CLI: the same spec is the same run.
        cli = submit_benchmark(engine, BASE_SPEC, data_base=FAKE)
        assert (str(cli.run_id), cli.created) == (body["run_id"], False)
        again = client.post("/api/bench/runs", json={"question_set": "fake-10", "models": []})
        assert (again.status_code, again.json()["run_id"]) == (200, body["run_id"])
        one = client.post(
            "/api/bench/runs", json={"question_set": "fake-10", "models": ["fake-small"]}
        )
        assert one.status_code == 201 and one.json()["run_id"] != body["run_id"]
        bad = client.post("/api/bench/runs", json={"question_set": "../etc"})
        assert (
            bad.status_code == 422 and "unknown question set" in bad.json()["detail"]["errors"][0]
        )
    # The API recorded runs only: nothing was claimed or executed.
    assert rows(engine, "SELECT count(*) AS n FROM attempts")[0]["n"] == 0
    with TestClient(create_app(settings=settings, engine=engine)) as client:
        off = client.post("/api/bench/runs", json={"question_set": "fake-10"})
    assert off.status_code == 422 and "disabled" in off.json()["detail"]["errors"][0]
