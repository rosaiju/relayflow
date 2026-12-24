"""The "research" backend and scorer against a synthetic harness (tests/fixtures/fake_research).

Real processes: each backend starts research_bridge.py under RELAYFLOW_RESEARCH_PYTHON
(here this interpreter); the fake harness starts a sleeping child as its "llama-server".
No database, no GPU (a fake nvidia-smi is first on PATH).
"""

from __future__ import annotations

import os
import threading
import time
import uuid
from pathlib import Path
from typing import Any

import pytest

from conftest import FakeResearch
from relayflow.bench import research
from relayflow.bench.backends import BackendBroken, ModelHost
from relayflow.bench.data import Item
from relayflow.tasks.registry import PermanentTaskError, TaskCancelled, TaskContext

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
    {"item_id": "slow", "benchmark": "fake_exact", "reference": "A", "fake": {"sleep": 60}},
    {"item_id": "crash", "benchmark": "fake_exact", "reference": "A", "fake": {"crash": True}},
]


def ctx(**kw: Any) -> TaskContext:
    return TaskContext(
        run_id=kw.pop("run_id", uuid.uuid4()),
        task_key="g00_00000",
        attempt_number=1,
        deadline=time.monotonic() + kw.pop("timeout", 60),
        resource="gpu0",
        **kw,
    )


def item(item_id: str) -> Item:
    entry = next(i for i in ITEMS if i["item_id"] == item_id)
    return Item(item_id, entry["benchmark"], "")


def alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    # a zombie child of a killed bridge is gone for our purposes
    stat = Path(f"/proc/{pid}/stat")
    return not stat.exists() or stat.read_text().split()[2] != "Z"


@pytest.fixture
def research_env(fake_research: FakeResearch) -> FakeResearch:
    fake_research.write(ITEMS)
    return fake_research


def loaded(env: FakeResearch, **options: Any) -> research.ResearchBackend:
    b = research.ResearchBackend({"port": 18191} | options, "gpu0")
    b.load(ctx(), "fake-model", {})
    return b


def test_load_generate_unload(research_env: FakeResearch) -> None:
    c = ctx()
    b = research.ResearchBackend(
        {
            "port": 18191,
            "expected": {
                "subset_sha256": research_env.sha("subset.json"),
                "items_sha256": research_env.sha("items.jsonl"),
                "registry_sha256": research_env.sha("registry.json"),
            },
        },
        "gpu0",
    )
    info = b.load(c, "fake-model", {})
    assert info.model == "fake-model"
    hello, server = info.detail["research"], info.detail["server"]
    assert hello["llama_build"] == "fake-b1" and "version: 1 (fake)" in hello["llama_version"]
    assert hello["gguf_size_ok"] and hello["cuda_visible_devices"] == "1"
    assert (
        server["gguf_sha256_verified"]
        == research_env.registry["models"]["fake-model"]["gguf_sha256"]
    )
    assert server["layers"] == "4/4" and server["args"][-1] == "1024"
    assert Path(info.detail["work_dir"]).is_relative_to(research_env.work / str(c.run_id))
    assert b.alive()

    rec = b.generate(c, item("q1"), seed=123)
    assert rec["final_text"] == "B" and rec["seed"] == 7  # the research seed rule, not ours
    assert rec["server_alive"]
    # an infrastructure failure after the harness's own retries is a result, as in the paper
    assert b.generate(c, item("q4"), seed=1)["status"] == "INFRASTRUCTURE_FAILURE"

    pid = int((research_env.root / "server.pid").read_text())
    b.unload()
    assert not alive(pid)
    assert not b.alive()


def test_refuses_changed_frozen_files(research_env: FakeResearch) -> None:
    b = research.ResearchBackend({"port": 18191, "expected": {"items_sha256": "0" * 64}}, "gpu0")
    with pytest.raises(PermanentTaskError, match="differ from the spec"):
        b.load(ctx(), "fake-model", {})


def test_refuses_gguf_with_wrong_hash(research_env: FakeResearch) -> None:
    research_env.registry["models"]["fake-model"]["gguf_sha256"] = "f" * 64
    research_env.write(ITEMS)
    with pytest.raises(PermanentTaskError, match="SHA-256 differs"):
        loaded(research_env)


def test_refuses_busy_gpu_and_broken_nvidia_smi(
    research_env: FakeResearch, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("FAKE_GPU_OTHERS", '["4242, python, 9000 MiB"]')
    with pytest.raises(BackendBroken, match="used by other processes"):
        loaded(research_env)
    monkeypatch.delenv("FAKE_GPU_OTHERS")
    monkeypatch.setenv("FAKE_NVSMI_FAIL", "1")
    with pytest.raises(BackendBroken, match="nvidia-smi failed"):
        loaded(research_env)
    assert not (research_env.root / "server.pid").exists()  # nothing was started


def test_unknown_item_is_permanent(research_env: FakeResearch) -> None:
    b = loaded(research_env)
    try:
        with pytest.raises(PermanentTaskError, match="not in the frozen subset"):
            b.generate(ctx(), Item("nope", "fake_exact", ""), seed=1)
        with pytest.raises(PermanentTaskError, match="is fake_exact, not other"):
            b.generate(ctx(), Item("q1", "other", ""), seed=1)
    finally:
        b.unload()


def test_bridge_crash_is_retryable_and_leaves_no_server(research_env: FakeResearch) -> None:
    b = loaded(research_env)
    with pytest.raises(BackendBroken, match="exited with code 3"):
        b.generate(ctx(), item("crash"), seed=1)
    assert not b.alive()
    b.unload()


def test_cancel_kills_bridge_and_server(research_env: FakeResearch) -> None:
    b = loaded(research_env)
    pid = int((research_env.root / "server.pid").read_text())
    c = ctx()
    threading.Timer(1.0, c.cancel_event.set).start()
    t0 = time.monotonic()
    with pytest.raises(TaskCancelled):
        b.generate(c, item("slow"), seed=1)
    assert time.monotonic() - t0 < 10
    assert not b.alive()
    time.sleep(0.2)
    assert not alive(pid)
    b.unload()


def test_scorer_judges_with_the_gpu_free(
    research_env: FakeResearch, monkeypatch: pytest.MonkeyPatch
) -> None:
    from relayflow.config import get_settings

    monkeypatch.setenv("RELAYFLOW_WORKER_RESOURCES", "gpu0,scoring")
    get_settings.cache_clear()
    c = ctx()
    b = loaded(research_env)
    raws = {i: b.generate(c, item(i), seed=1) for i in ("q1", "q2", "q3", "q4")}
    assert (research_env.root / "gpu_in_use").exists()
    host = ModelHost("gpu0")
    host._backend, host._key = b, ("research", "{}", "fake-model")  # as if loaded by a step
    results = [
        {"model": "fake-model", "item_id": i, "benchmark": item(i).benchmark, "raw": r}
        for i, r in raws.items()
    ]
    monkeypatch.setattr(research.backends, "host_for", lambda resource: host)
    scores = {s["item_id"]: s for s in research.research_scorer(results, {"port": 18191}, c)}
    assert {i: s["correct"] for i, s in scores.items()} == {
        "q1": True,
        "q2": False,
        "q3": True,
        "q4": False,
    }
    assert scores["q4"]["status"] == "INFRASTRUCTURE_FAILURE"
    assert scores["q3"]["detail"]["judge_saw_free_gpu"]  # the model was unloaded first
    assert host._backend is None and not b.alive()
    assert (research_env.work / str(c.run_id) / "score-1" / "judge.jsonl").exists()


def test_scorer_refuses_worker_without_the_gpu(
    research_env: FakeResearch, monkeypatch: pytest.MonkeyPatch
) -> None:
    from relayflow.config import get_settings

    monkeypatch.setenv("RELAYFLOW_WORKER_RESOURCES", "scoring")
    get_settings.cache_clear()
    with pytest.raises(PermanentTaskError, match="worker holding gpu0"):
        research.research_scorer([], {}, ctx())


def test_list_items_has_ids_only(research_env: FakeResearch) -> None:
    assert research.list_items() == [
        {"item_id": i["item_id"], "benchmark": i["benchmark"]} for i in ITEMS
    ]


def test_not_configured(monkeypatch: pytest.MonkeyPatch) -> None:
    from relayflow.config import get_settings

    monkeypatch.delenv("RELAYFLOW_RESEARCH_PYTHON", raising=False)
    get_settings.cache_clear()
    try:
        with pytest.raises(PermanentTaskError, match="RELAYFLOW_RESEARCH_PYTHON"):
            research.research_config()
    finally:
        get_settings.cache_clear()


class _Stub:
    def __init__(self) -> None:
        self.unloaded = False

    def unload(self) -> None:
        self.unloaded = True

    def alive(self) -> bool:
        return True


def test_exclusive_unloads_and_blocks_other_slots() -> None:
    host = ModelHost("gpu0")
    stub = _Stub()
    host._backend, host._key = stub, ("x", "{}", "m")  # type: ignore[assignment]
    c = ctx()
    outcome: list[str] = []

    def other() -> None:
        try:
            with host.use(c, "fake", {}, "m", {}):
                outcome.append("entered")
        except TaskCancelled:
            outcome.append("cancelled while waiting")

    with host.exclusive(c):
        assert stub.unloaded and host._backend is None
        t = threading.Thread(target=other, daemon=True)
        t.start()
        time.sleep(0.5)
        assert outcome == []  # cannot load or use a model while the resource is held
        c.cancel_event.set()
        t.join(timeout=5)
    assert outcome == ["cancelled while waiting"]
    assert not host._loading  # released again


def test_selection_is_seeded_and_stratified() -> None:
    import importlib.util

    path = Path(__file__).resolve().parents[2] / "scripts" / "research_items.py"
    spec = importlib.util.spec_from_file_location("research_items", path)
    assert spec and spec.loader
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    items = [{"item_id": f"{b}/{n:03d}", "benchmark": b} for b in ("a", "b") for n in range(50)]
    first = mod.select(items, {"a": 3, "b": 2}, 7)
    assert first == mod.select(list(reversed(items)), {"a": 3, "b": 2}, 7)  # order-free
    assert [c["benchmark"] for c in first] == ["a", "a", "a", "b", "b"]
    assert first != mod.select(items, {"a": 3, "b": 2}, 8)
    with pytest.raises(SystemExit, match="51 requested"):
        mod.select(items, {"a": 51}, 7)
