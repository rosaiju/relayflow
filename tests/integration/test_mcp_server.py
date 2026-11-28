"""The MCP server's four tools, through a real MCP client session.

Chain under test: MCP client -> MCP server (relayflow.bench.mcp_server) -> HTTP -> the
RelayFlow API (FastAPI TestClient) -> real PostgreSQL. The cancel test also runs real
workers with fake model server processes, so steps are in flight when it cancels.
"""

from __future__ import annotations

import copy
import json
import threading
from collections.abc import Awaitable, Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any
from uuid import UUID

import anyio
import pytest
from fastapi.testclient import TestClient
from mcp.client import Client
from sqlalchemy import Engine, text

from relayflow.api.app import create_app
from relayflow.bench import backends
from relayflow.bench.mcp_server import build_server
from relayflow.config import Settings, get_settings
from relayflow.engine import ops
from relayflow.scheduler.main import Scheduler
from relayflow.testing import check_invariants, run_status, wait_for
from relayflow.worker.main import Worker

ROOT = Path(__file__).resolve().parents[2]
FAKE = ROOT / "benchmarks" / "fake"
BASE_SPEC: dict[str, Any] = json.loads((FAKE / "fake-10.json").read_text("utf-8"))


def write_spec(spec_dir: Path, name: str, seconds_per_item: float) -> None:
    spec = copy.deepcopy(BASE_SPEC)
    spec["name"] = name
    spec["backend"]["options"] |= {"load_seconds": 0.3, "seconds_per_item": seconds_per_item}
    spec["generation"] = {
        "max_attempts": 3,
        "timeout_seconds": 30,
        "backoff_base_seconds": 0.2,
        "backoff_max_seconds": 0.5,
    }
    (spec_dir / f"{name}.json").write_text(json.dumps(spec), encoding="utf-8")


@pytest.fixture(autouse=True)
def bench_env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Iterator[None]:
    monkeypatch.setenv("RELAYFLOW_BENCH_DATA_DIR", str(FAKE))
    monkeypatch.setenv("RELAYFLOW_BENCH_FAKE_DIR", str(tmp_path / "fake-gpu"))
    get_settings.cache_clear()
    yield
    backends.shutdown_all()
    get_settings.cache_clear()


@pytest.fixture
def spec_dir(tmp_path: Path) -> Path:
    d = tmp_path / "specs"
    d.mkdir()
    write_spec(d, "mcp-fast", 0.05)
    write_spec(d, "mcp-slow", 0.6)
    return d


@pytest.fixture
def http(engine: Engine, settings: Settings, spec_dir: Path) -> Iterator[TestClient]:
    app_settings = settings.model_copy(
        update={"bench_spec_dir": str(spec_dir), "bench_data_dir": str(FAKE)}
    )
    with TestClient(create_app(settings=app_settings, engine=engine)) as client:
        yield client


Call = Callable[[str, dict[str, Any]], Awaitable[Any]]


def with_session(http: TestClient, body: Callable[[Client, Call], Awaitable[None]]) -> None:
    """Run `body` against a connected MCP client (the SDK's in-memory transport)."""

    async def main() -> None:
        async with Client(build_server(http)) as client:

            async def call(tool: str, args: dict[str, Any]) -> Any:
                result = await client.call_tool(tool, args)
                if result.is_error:
                    return ToolFailed(result.content[0].text)  # type: ignore[union-attr]
                content = result.structured_content
                assert content is not None, result
                # The SDK wraps non-object return values as {"result": ...}.
                return content["result"] if set(content) == {"result"} else content

            await body(client, call)

    anyio.run(main)


class ToolFailed:
    def __init__(self, message: str) -> None:
        self.message = message

    def __repr__(self) -> str:
        return f"ToolFailed({self.message!r})"


def call_once(http: TestClient, tool: str, args: dict[str, Any]) -> Any:
    out: list[Any] = []

    async def body(_: Client, call: Call) -> None:
        out.append(await call(tool, args))

    with_session(http, body)
    return out[0]


def test_lists_exactly_the_four_tools(http: TestClient) -> None:
    names: list[str] = []

    async def body(session: Client, _: Call) -> None:
        names.extend(t.name for t in (await session.list_tools()).tools)

    with_session(http, body)
    assert sorted(names) == ["cancel_run", "list_runs", "run_status", "start_run"]


def test_start_run_returns_run_id_and_never_duplicates(http: TestClient, engine: Engine) -> None:
    first = call_once(http, "start_run", {"question_set": "mcp-fast"})
    assert first["created"] is True and first["benchmark"] == "mcp-fast"
    assert first["models"] == ["fake-small", "fake-large"]
    run_id = UUID(first["run_id"])
    assert run_status(engine, run_id) == "running"

    again = call_once(http, "start_run", {"question_set": "mcp-fast", "models": []})
    assert (again["run_id"], again["created"]) == (first["run_id"], False)

    subset = call_once(http, "start_run", {"question_set": "mcp-fast", "models": ["fake-large"]})
    assert subset["created"] is True and subset["run_id"] != first["run_id"]
    assert subset["models"] == ["fake-large"] and subset["benchmark"].startswith("mcp-fast-")
    with engine.connect() as conn:
        n = conn.execute(
            text("SELECT count(*) FROM tasks WHERE run_id = :r"), {"r": subset["run_id"]}
        ).scalar_one()
    assert n == 11  # 1 model x 10 items + score


@pytest.mark.parametrize(
    ("args", "message"),
    [
        ({"question_set": "nope"}, "unknown question set 'nope'; available: ['mcp-fast'"),
        ({"question_set": "mcp-fast", "models": ["gpt-x"]}, "models ['gpt-x'] are not in"),
    ],
)
def test_start_run_rejects_unknown_input(
    http: TestClient, engine: Engine, args: dict[str, Any], message: str
) -> None:
    out = call_once(http, "start_run", args)
    assert isinstance(out, ToolFailed) and "HTTP 422" in out.message and message in out.message
    with engine.connect() as conn:
        assert conn.execute(text("SELECT count(*) FROM runs")).scalar_one() == 0


def test_start_run_disabled_without_spec_dir(engine: Engine, settings: Settings) -> None:
    with TestClient(create_app(settings=settings, engine=engine)) as client:
        out = call_once(client, "start_run", {"question_set": "fake-10"})
    assert isinstance(out, ToolFailed) and "RELAYFLOW_BENCH_SPEC_DIR" in out.message


def test_run_status_reports_progress_from_the_api(http: TestClient) -> None:
    run_id = call_once(http, "start_run", {"question_set": "mcp-fast"})["run_id"]
    status = call_once(http, "run_status", {"run_id": run_id})
    assert status == http.get(f"/api/bench/runs/{run_id}").json() | {"db_now": status["db_now"]}
    assert [
        (m["model"], m["total"], m["done"], m["failed"], m["remaining"]) for m in status["models"]
    ] == [("fake-small", 10, 0, 0, 10), ("fake-large", 10, 0, 0, 10)]
    [gpu] = status["resources"]
    assert gpu["resource"] == "gpu0" and gpu["worker"] is None
    assert gpu["eta_seconds"] is None and "no finished item yet" in gpu["eta_basis"]

    bad = call_once(http, "run_status", {"run_id": "not-a-uuid"})
    assert isinstance(bad, ToolFailed) and "must be a UUID" in bad.message
    missing = call_once(http, "run_status", {"run_id": "00000000-0000-0000-0000-000000000000"})
    assert isinstance(missing, ToolFailed) and "HTTP 404" in missing.message


def test_list_runs_newest_first(http: TestClient) -> None:
    a = call_once(http, "start_run", {"question_set": "mcp-fast"})["run_id"]
    b = call_once(http, "start_run", {"question_set": "mcp-slow"})["run_id"]
    runs = call_once(http, "list_runs", {})
    assert [(r["id"], r["benchmark"], r["status"], r["steps_total"]) for r in runs] == [
        (b, "mcp-slow", "running", 20),
        (a, "mcp-fast", "running", 20),
    ]
    assert [r["id"] for r in call_once(http, "list_runs", {"limit": 1})] == [b]
    assert isinstance(call_once(http, "list_runs", {"limit": 0}), ToolFailed)


def test_cancel_run_refuses_non_benchmark_and_finished_runs(
    http: TestClient, engine: Engine
) -> None:
    doc = {"title": "t", "text": "Herons wade."}
    other = http.post("/api/runs", json={"workflow_name": "document-processing", "input": doc})
    out = call_once(http, "cancel_run", {"run_id": other.json()["run_id"]})
    assert isinstance(out, ToolFailed) and "HTTP 404" in out.message
    assert run_status(engine, UUID(other.json()["run_id"])) == "running"  # untouched

    run_id = call_once(http, "start_run", {"question_set": "mcp-fast"})["run_id"]
    ops.request_cancel(engine, UUID(run_id))
    out = call_once(http, "cancel_run", {"run_id": run_id})
    assert isinstance(out, ToolFailed) and "already cancelled" in out.message


@contextmanager
def bench_workers(settings: Settings, engine: Engine) -> Iterator[None]:
    common = {"worker_group_hold_seconds": 10.0}
    gen = Worker(
        settings.model_copy(
            update=common
            | {
                "worker_name": "gpu-worker",
                "worker_resources": "gpu0",
                "worker_task_types": "bench.generate",
                "worker_concurrency": 2,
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
    for w in (gen, scorer):
        wait_for(w._resources_held.is_set, timeout=10)
    try:
        yield
    finally:
        for w in (gen, scorer):
            w.request_stop()
        scheduler.request_stop()
        for t in threads:
            t.join(timeout=20)


def rows(engine: Engine, sql: str, **params: Any) -> list[dict[str, Any]]:
    with engine.connect() as conn:
        return [dict(r) for r in conn.execute(text(sql), params).mappings()]


def test_cancel_mid_run_keeps_results_and_stores_none_twice(
    http: TestClient, engine: Engine, settings: Settings
) -> None:
    run_id = call_once(http, "start_run", {"question_set": "mcp-slow"})["run_id"]
    with bench_workers(settings, engine):
        # Cancel while steps are in flight and some results are already stored.
        wait_for(
            lambda: (
                (s := http.get(f"/api/bench/runs/{run_id}").json())
                and sum(m["results_stored"] for m in s["models"]) >= 3
                and len(s["running"]) >= 1
            ),
            timeout=60,
        )
        before = {
            (r["model"], r["item_id"]): r["content_sha256"]
            for r in rows(engine, "SELECT * FROM bench_results WHERE run_id = :r", r=run_id)
        }
        out = call_once(http, "cancel_run", {"run_id": run_id})
        assert out["status"] in ("cancelling", "cancelled")
        assert out["kept"]["results_stored"] >= len(before)
        wait_for(lambda: run_status(engine, UUID(run_id)) == "cancelled", timeout=30)
        # Cancelled is final: workers never claim this run again.
        attempts_at_end = rows(engine, "SELECT count(*) AS n FROM attempts")[0]["n"]
        anyio.run(anyio.sleep, 1.5)
        assert rows(engine, "SELECT count(*) AS n FROM attempts")[0]["n"] == attempts_at_end

    results = rows(engine, "SELECT * FROM bench_results WHERE run_id = :r", r=run_id)
    after = {(r["model"], r["item_id"]): r["content_sha256"] for r in results}
    assert len(after) == len(results)  # one result per (model, item), never two
    assert {k: after[k] for k in before} == before  # nothing stored before the cancel is lost
    succeeded = rows(
        engine,
        "SELECT input->'params'->>'model' AS m, input->'params'->>'item_id' AS i FROM tasks "
        "WHERE run_id = :r AND task_type = 'bench.generate' AND status = 'succeeded'",
        r=run_id,
    )
    assert {(s["m"], s["i"]) for s in succeeded} == set(after)  # every success has its result
    tasks = rows(
        engine,
        "SELECT status, count(*) AS n FROM tasks WHERE run_id = :r GROUP BY status",
        r=run_id,
    )
    assert {t["status"] for t in tasks} <= {"succeeded", "cancelled"}
    assert len(after) < 20  # the cancel really stopped work

    final = call_once(http, "run_status", {"run_id": run_id})
    assert final["status"] == "cancelled"
    assert sum(m["results_stored"] for m in final["models"]) == len(after)
    assert check_invariants(engine) == []
