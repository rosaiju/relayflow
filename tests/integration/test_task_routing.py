"""Task-type routing: declared types, plugin handler modules, and type-filtered claims.

A type declared with RELAYFLOW_DECLARED_TASK_TYPES may appear in a definition, but only
a worker that loaded a handler for it (RELAYFLOW_TASK_MODULES) may claim it. A worker
without the handler leaves it queued rather than failing it as unsupported.
"""

from __future__ import annotations

import sys
import textwrap
import threading
from collections.abc import Iterator
from pathlib import Path

import pytest
from sqlalchemy import Engine

from relayflow.config import Settings, get_settings
from relayflow.engine import claim_task, register_workflow, submit_run
from relayflow.engine.errors import ValidationFailed
from relayflow.tasks import registry
from relayflow.testing import check_invariants, run_status, task_states, wait_for
from relayflow.worker.main import Worker

PLUGIN_TYPE = "plugin.echo"
PLUGIN_WORKFLOW = {
    "name": "plugin-echo",
    "version": 1,
    "tasks": [{"key": "echo", "type": PLUGIN_TYPE, "max_attempts": 1}],
}


@pytest.fixture
def declared(monkeypatch: pytest.MonkeyPatch) -> Iterator[None]:
    """Declare the plugin type for this test only (settings are cached per process)."""
    monkeypatch.setenv("RELAYFLOW_DECLARED_TASK_TYPES", PLUGIN_TYPE)
    get_settings.cache_clear()
    yield
    get_settings.cache_clear()


@pytest.fixture
def plugin_loaded(
    declared: None, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> Iterator[None]:
    """Load a handler module through RELAYFLOW_TASK_MODULES, as a specialised worker would."""
    (tmp_path / "echo_plugin.py").write_text(
        textwrap.dedent(
            f"""
            from relayflow.tasks.registry import task_type

            @task_type({PLUGIN_TYPE!r})
            def echo(ctx, task_input):
                return {{"echo": task_input["run_input"].get("value")}}
            """
        ),
        encoding="utf-8",
    )
    monkeypatch.syspath_prepend(str(tmp_path))
    monkeypatch.setenv("RELAYFLOW_TASK_MODULES", "echo_plugin")
    get_settings.cache_clear()
    monkeypatch.setattr(registry, "_plugins_loaded", False)
    yield
    registry._REGISTRY.pop(PLUGIN_TYPE, None)
    sys.modules.pop("echo_plugin", None)
    monkeypatch.setattr(registry, "_plugins_loaded", False)


def test_undeclared_type_is_rejected(engine: Engine) -> None:
    with pytest.raises(ValidationFailed, match="unsupported task type"):
        register_workflow(engine, PLUGIN_WORKFLOW)


def test_declared_type_is_accepted_but_not_executable_here(engine: Engine, declared: None) -> None:
    register_workflow(engine, PLUGIN_WORKFLOW)
    assert PLUGIN_TYPE in registry.registered_types()
    assert PLUGIN_TYPE not in registry.executable_types()


def test_claim_filter_skips_other_types(engine: Engine, declared: None) -> None:
    register_workflow(engine, PLUGIN_WORKFLOW)
    plugin_run = submit_run(engine, workflow_name="plugin-echo", input={}).run_id
    builtin_run = submit_run(engine, workflow_name="test-chain", input={}).run_id

    claimed = claim_task(
        engine, worker_id="w", lease_seconds=60, task_types=registry.executable_types()
    )
    assert claimed is not None and claimed.run_id == builtin_run
    # Nothing else this worker can run: the plugin task stays queued, untouched.
    assert (
        claim_task(engine, worker_id="w", lease_seconds=60, task_types=registry.executable_types())
        is None
    )
    assert task_states(engine, plugin_run) == {"echo": "queued"}
    # An unfiltered claim (the old behaviour) would take it.
    assert claim_task(engine, worker_id="w", lease_seconds=60) is not None


def _run_worker(settings: Settings, engine: Engine) -> tuple[Worker, threading.Thread]:
    worker = Worker(settings, engine)
    thread = threading.Thread(target=worker.run, daemon=True)
    thread.start()
    return worker, thread


def test_worker_without_handler_leaves_declared_task_queued(
    engine: Engine, settings: Settings, declared: None
) -> None:
    register_workflow(engine, PLUGIN_WORKFLOW)
    run_id = submit_run(engine, workflow_name="plugin-echo", input={"value": 1}).run_id
    worker, thread = _run_worker(settings, engine)
    try:
        wait_for(lambda: worker.in_flight() == 0, timeout=5)
        threading.Event().wait(1.0)  # several poll intervals
        assert task_states(engine, run_id) == {"echo": "queued"}
    finally:
        worker.request_stop()
        thread.join(timeout=15)


def test_worker_with_plugin_module_runs_declared_task(
    engine: Engine, settings: Settings, plugin_loaded: None
) -> None:
    register_workflow(engine, PLUGIN_WORKFLOW)
    run_id = submit_run(engine, workflow_name="plugin-echo", input={"value": 7}).run_id
    worker, thread = _run_worker(settings, engine)
    try:
        assert PLUGIN_TYPE in worker.task_types
        wait_for(lambda: run_status(engine, run_id) == "succeeded", timeout=15)
    finally:
        worker.request_stop()
        thread.join(timeout=15)
    assert check_invariants(engine) == []


def test_worker_task_types_restricts_claims(
    engine: Engine, settings: Settings, plugin_loaded: None
) -> None:
    register_workflow(engine, PLUGIN_WORKFLOW)
    builtin_run = submit_run(engine, workflow_name="test-chain", input={}).run_id
    plugin_run = submit_run(engine, workflow_name="plugin-echo", input={"value": 1}).run_id
    only_plugin = settings.model_copy(update={"worker_task_types": PLUGIN_TYPE})
    worker, thread = _run_worker(only_plugin, engine)
    try:
        assert worker.task_types == [PLUGIN_TYPE]
        wait_for(lambda: run_status(engine, plugin_run) == "succeeded", timeout=15)
        assert task_states(engine, builtin_run)["a"] == "queued"
    finally:
        worker.request_stop()
        thread.join(timeout=15)


def test_worker_task_types_must_be_executable(settings: Settings, engine: Engine) -> None:
    with pytest.raises(ValueError, match="no handler here"):
        Worker(settings.model_copy(update={"worker_task_types": "nope.missing"}), engine)
