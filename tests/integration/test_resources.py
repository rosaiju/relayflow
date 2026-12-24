"""Spec 1.3 engine features with plain demo tasks: resource routing, group preference and
hold, completion hooks, and exclusive worker resources."""

from __future__ import annotations

from typing import Any

import pytest
from sqlalchemy import Engine, text

from relayflow.config import Settings
from relayflow.engine import claim_task, complete_attempt, register_workflow, submit_run
from relayflow.engine.errors import ValidationFailed
from relayflow.testing import check_invariants
from relayflow.worker.main import ResourceBusy, Worker

GROUPED: dict[str, Any] = {
    "name": "grouped",
    "version": 1,
    "tasks": [
        {"key": "a1", "type": "demo.noop", "resource": "gpu0", "group": "A"},
        {"key": "a2", "type": "demo.noop", "resource": "gpu0", "group": "A"},
        {"key": "b1", "type": "demo.noop", "resource": "gpu0", "group": "B"},
        {"key": "c1", "type": "demo.noop", "resource": "gpu1", "group": "C"},
        {"key": "free", "type": "demo.noop"},
    ],
}
CLAIM: dict[str, Any] = {"worker_id": "w", "lease_seconds": 30}


def test_v12_definitions_normalize_unchanged(engine: Engine) -> None:
    # No resource/group keys appear unless set, so existing definitions stay identical (200).
    from relayflow.catalog import DOCUMENT_PROCESSING_V1

    assert register_workflow(engine, DOCUMENT_PROCESSING_V1).created is False


def test_resource_and_group_validation(engine: Engine) -> None:
    bad = {
        "name": "bad",
        "version": 1,
        "tasks": [{"key": "x", "type": "demo.noop", "resource": "GPU 0", "group": ""}],
    }
    with pytest.raises(ValidationFailed) as exc:
        register_workflow(engine, bad)
    assert any("resource must match" in e for e in exc.value.errors)
    assert any("group must be" in e for e in exc.value.errors)


def test_claims_respect_resources_and_prefer_the_group(engine: Engine) -> None:
    register_workflow(engine, GROUPED)
    submit_run(engine, workflow_name="grouped", input={})
    free = claim_task(engine, **CLAIM)  # holds nothing: only the untagged task
    assert free is not None and free.task_key == "free"
    assert claim_task(engine, **CLAIM) is None
    b = claim_task(engine, **CLAIM, resources=["gpu0"], prefer_group="B")
    assert b is not None and b.task_key == "b1" and (b.resource, b.group) == ("gpu0", "B")
    a = claim_task(engine, **CLAIM, resources=["gpu0"], prefer_group="B")  # B exhausted
    assert a is not None and a.group == "A"
    c = claim_task(engine, **CLAIM, resources=["gpu1"])
    assert c is not None and c.task_key == "c1"


def test_group_hold_waits_for_a_retry_due_soon(engine: Engine) -> None:
    register_workflow(engine, GROUPED)
    run_id = submit_run(engine, workflow_name="grouped", input={}).run_id
    with engine.begin() as conn:  # a1 and a2 are "in backoff" for 5 more seconds
        conn.execute(
            text(
                "UPDATE tasks SET available_at = now() + interval '5 seconds' "
                "WHERE run_id = :r AND task_key IN ('a1','a2')"
            ),
            {"r": run_id},
        )
    # A is due within the 10 s hold: nothing else (B, or untagged work) is claimed.
    held = claim_task(engine, **CLAIM, resources=["gpu0"], prefer_group="A", group_hold_seconds=10)
    assert held is None
    # A is due later than a 2 s hold: switch (b1 sorts before "free").
    switch = claim_task(engine, **CLAIM, resources=["gpu0"], prefer_group="A", group_hold_seconds=2)
    assert switch is not None and switch.task_key == "b1"


def test_completion_hook_commits_with_the_success_or_not_at_all(engine: Engine) -> None:
    register_workflow(engine, GROUPED)
    submit_run(engine, workflow_name="grouped", input={})
    claimed = claim_task(engine, **CLAIM)
    assert claimed is not None

    def failing_hook(conn: Any, run: Any, task: Any, attempt: Any) -> None:
        conn.execute(
            text("INSERT INTO events (run_id, kind, message) VALUES (:r, 'x', 'x')"),
            {"r": run["id"]},
        )
        raise RuntimeError("side record failed")

    with pytest.raises(RuntimeError):
        complete_attempt(
            engine,
            attempt_id=claimed.attempt_id,
            lease_token=claimed.lease_token,
            output={"ok": True},
            on_complete=failing_hook,
        )
    with engine.connect() as conn:
        status = conn.execute(
            text("SELECT status FROM tasks WHERE id = :t"), {"t": claimed.task_id}
        ).scalar_one()
        stray = conn.execute(text("SELECT count(*) FROM events WHERE kind = 'x'")).scalar_one()
    assert (status, stray) == ("running", 0)  # nothing committed; the attempt still owns it

    seen: list[str] = []
    assert complete_attempt(
        engine,
        attempt_id=claimed.attempt_id,
        lease_token=claimed.lease_token,
        output={"ok": True},
        on_complete=lambda conn, run, task, attempt: seen.append(task["status"]),
    )
    assert seen == ["running"]  # hook sees the locked row as read before the update
    assert check_invariants(engine) == []


def test_two_workers_cannot_hold_one_resource(engine: Engine, settings: Settings) -> None:
    gpu = settings.model_copy(update={"worker_resources": "gpu0,gpu1"})
    first = Worker(gpu, engine)
    first._acquire_resources(startup=True)
    try:
        with pytest.raises(ResourceBusy, match="gpu1"):
            Worker(
                settings.model_copy(update={"worker_resources": "gpu1"}), engine
            )._acquire_resources(startup=True)
    finally:
        first._drop_resource_conn()
    other = Worker(settings.model_copy(update={"worker_resources": "gpu1"}), engine)
    other._acquire_resources(startup=True)
    other._drop_resource_conn()
    # Released for real: no advisory lock is left in any session (regression: the lock's
    # connection used to go back to the pool still holding it).
    with engine.connect() as conn:
        left = conn.execute(
            text(
                # Advisory locks are per database; other databases may be in use by other tests.
                "SELECT count(*) FROM pg_locks WHERE locktype = 'advisory' AND database = "
                "(SELECT oid FROM pg_database WHERE datname = current_database())"
            )
        ).scalar_one()
    assert left == 0
