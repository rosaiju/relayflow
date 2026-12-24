"""LISTEN/NOTIFY wake-ups (spec 6.11, 7.1) against real PostgreSQL.

The engine must stay correct when notifications are lost, so most tests use a poll interval
far longer than the time they allow: only a notification, a reconnect or the due time of a
retry can explain the task starting early.
"""

from __future__ import annotations

import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any
from uuid import UUID

import psycopg
import pytest
from sqlalchemy import Engine, text

from relayflow.config import Settings
from relayflow.engine import (
    READY_CHANNEL,
    claim_next,
    claim_task,
    complete_attempt,
    fail_attempt,
    recover_expired,
    release_attempt,
    retry_run,
    submit_run,
)
from relayflow.testing import (
    attempts_for,
    force_available_now,
    force_lease_expiry,
    run_status,
    wait_for,
)
from relayflow.worker.listener import APPLICATION_NAME, ReadyListener
from relayflow.worker.main import Worker

LONG_POLL = 30.0
FAST = 3.0  # generous for a loaded machine, still a tenth of LONG_POLL


# ----------------------------------------------------------------- helpers


@contextmanager
def listening(db_url: str) -> Iterator[Any]:
    """A plain listener; calling the yielded function returns how many arrived."""
    url = db_url.replace("postgresql+psycopg", "postgresql")
    with psycopg.connect(url, autocommit=True) as conn:
        conn.execute(f"LISTEN {READY_CHANNEL}")

        def received(timeout: float = 0.5) -> int:
            return len(list(conn.notifies(timeout=timeout)))

        yield received


@contextmanager
def workers(
    engine: Engine, settings: Settings, n: int = 1, **update: Any
) -> Iterator[list[Worker]]:
    pool = [
        Worker(settings.model_copy(update={"worker_name": f"w{i}"} | update), engine)
        for i in range(n)
    ]
    threads = [threading.Thread(target=w.run, daemon=True) for w in pool]
    for t in threads:
        t.start()
    try:
        yield pool
    finally:
        for w in pool:
            w.request_stop()
        for t in threads:
            t.join(timeout=15)
        assert not any(t.is_alive() for t in threads)


def listener_pids(admin: Engine) -> list[int]:
    with admin.connect() as conn:
        return list(
            conn.execute(
                text(
                    "SELECT pid FROM pg_stat_activity WHERE application_name = :a "
                    "AND datname = current_database() AND state = 'idle' AND query LIKE 'LISTEN%'"
                ),
                {"a": APPLICATION_NAME},
            ).scalars()
        )


def submit(engine: Engine, workflow: str = "bench-noop", **run_input: Any) -> UUID:
    return submit_run(engine, workflow_name=workflow, input=run_input).run_id


def claim(engine: Engine) -> Any:
    claimed = claim_task(engine, worker_id="t", lease_seconds=30)
    assert claimed is not None
    return claimed


def seconds_to_start(engine: Engine, run_id: UUID, key: str, attempt: int = 1) -> float:
    """From the moment the task may be claimed to its claim, in PostgreSQL time."""
    with engine.connect() as conn:
        return float(
            conn.execute(
                text(
                    "SELECT EXTRACT(EPOCH FROM a.started_at - t.available_at) FROM attempts a "
                    "JOIN tasks t ON t.id = a.task_id WHERE a.run_id = :r AND t.task_key = :k "
                    "AND a.attempt_number = :n"
                ),
                {"r": run_id, "k": key, "n": attempt},
            ).scalar_one()
        )


# ----------------------------------------------------------------- who notifies


def test_every_path_that_queues_a_task_notifies(engine: Engine, db_url: str) -> None:
    with listening(db_url) as received:
        run_id = submit(engine, "test-chain")
        assert received() == 1, "submission"

        a = claim(engine)
        assert received() == 0, "a claim makes nothing claimable"
        complete_attempt(engine, attempt_id=a.attempt_id, lease_token=a.lease_token, output={})
        assert received() == 1, "promotion of a dependent task"

        b = claim(engine)
        release_attempt(engine, attempt_id=b.attempt_id, lease_token=b.lease_token)
        assert received() == 1, "release"

        b = claim(engine)
        fail_attempt(engine, attempt_id=b.attempt_id, lease_token=b.lease_token, error="x")
        assert received() == 1, "automatic retry"

        force_available_now(engine, b.task_id)
        b = claim(engine)
        force_lease_expiry(engine, b.attempt_id)
        assert recover_expired(engine).expired == 1
        assert received() == 1, "lease expiry"

        force_available_now(engine, b.task_id)
        b = claim(engine)
        fail_attempt(
            engine, attempt_id=b.attempt_id, lease_token=b.lease_token, error="x", retryable=False
        )
        assert run_status(engine, run_id) == "failed"
        assert received() == 0, "a terminal failure makes nothing claimable"
        retry_run(engine, run_id)
        assert received() == 1, "manual retry"


def test_timeout_recovery_notifies(engine: Engine, db_url: str) -> None:
    submit(engine, "test-timeout", seconds=5)
    claimed = claim(engine)
    with engine.begin() as conn:
        conn.execute(
            text("UPDATE attempts SET started_at = now() - interval '1 hour' WHERE id = :i"),
            {"i": claimed.attempt_id},
        )
    with listening(db_url) as received:
        assert recover_expired(engine).timed_out == 1
        assert received() == 1


def test_rolled_back_completion_sends_no_notification(engine: Engine, db_url: str) -> None:
    submit(engine, "test-chain")
    a = claim(engine)

    def break_transaction(conn: Any, *_: Any) -> None:
        # Queue a notification the way the engine does, then fail before the commit.
        conn.execute(text("SELECT pg_notify(:c, '')"), {"c": READY_CHANNEL})
        raise RuntimeError("side record failed")

    with listening(db_url) as received:
        with pytest.raises(RuntimeError, match="side record"):
            complete_attempt(
                engine,
                attempt_id=a.attempt_id,
                lease_token=a.lease_token,
                output={},
                on_complete=break_transaction,
            )
        assert received() == 0
        assert complete_attempt(
            engine, attempt_id=a.attempt_id, lease_token=a.lease_token, output={}
        )
        assert received() == 1


def test_rolled_back_submission_sends_no_notification(
    engine: Engine, db_url: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    from relayflow.engine import ops

    real_event = ops._event

    def fail_at_the_end(conn: Any, run_id: Any, kind: str, *a: Any, **kw: Any) -> None:
        real_event(conn, run_id, kind, *a, **kw)
        if kind == "run_submitted":
            conn.execute(text("SELECT 1/0"))

    monkeypatch.setattr(ops, "_event", fail_at_the_end)
    with listening(db_url) as received:
        with pytest.raises(Exception, match="division by zero"):
            submit(engine)
        assert received() == 0


# ----------------------------------------------------------------- waking up


def test_idle_worker_starts_new_work_long_before_the_next_poll(
    engine: Engine, admin_engine: Engine, settings: Settings
) -> None:
    with workers(engine, settings, poll_interval_seconds=LONG_POLL):
        wait_for(lambda: listener_pids(admin_engine), timeout=10)
        time.sleep(0.5)  # the claim that follows the connect is over: the worker is waiting
        run_id = submit(engine, "test-chain")
        wait_for(lambda: run_status(engine, run_id) == "succeeded", timeout=FAST * 2)
    for key in ("a", "b", "c"):
        assert seconds_to_start(engine, run_id, key) < FAST


def test_notification_between_failed_claim_and_wait_is_not_missed(
    engine: Engine, settings: Settings, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Deterministic interleaving: the task is committed and its notification handled after
    the claim came back empty and before the worker starts to wait."""
    from relayflow.worker import main

    submitted: list[UUID] = []
    real_claim = main.claim_next
    woken = threading.Event()

    def claim_then_race(*a: Any, **kw: Any) -> Any:
        result = real_claim(*a, **kw)
        if armed.is_set() and result.task is None and not submitted:
            woken.clear()
            submitted.append(submit(engine))
            assert woken.wait(10), "the listener never saw the notification"
        return result

    armed = threading.Event()
    monkeypatch.setattr(main, "claim_next", claim_then_race)
    with workers(engine, settings, poll_interval_seconds=LONG_POLL) as (worker,):
        real_wake = worker._wake.set

        def wake() -> None:
            real_wake()
            woken.set()

        worker._listener._on_ready = wake
        time.sleep(1.0)
        armed.set()
        real_wake()  # one more claim, which finds nothing and then races with the submission
        wait_for(lambda: submitted and run_status(engine, submitted[0]) == "succeeded", timeout=15)
    assert seconds_to_start(engine, submitted[0], "n") < FAST


def test_stop_is_prompt_with_a_long_poll_interval(engine: Engine, settings: Settings) -> None:
    worker = Worker(settings.model_copy(update={"poll_interval_seconds": LONG_POLL}), engine)
    thread = threading.Thread(target=worker.run, daemon=True)
    thread.start()
    time.sleep(1.5)
    t0 = time.monotonic()
    worker.request_stop()
    thread.join(timeout=10)
    assert not thread.is_alive()
    assert time.monotonic() - t0 < FAST
    assert not worker._listener._thread.is_alive()


# ----------------------------------------------------------------- lost notifications


def test_task_runs_by_polling_when_every_notification_is_lost(
    engine: Engine, settings: Settings, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(ReadyListener, "_run", lambda self: None)  # nobody ever listens
    with workers(engine, settings, poll_interval_seconds=1.0):
        time.sleep(0.5)
        run_id = submit(engine, "test-chain")
        wait_for(lambda: run_status(engine, run_id) == "succeeded", timeout=15)


def test_listener_reconnects_and_checks_for_work_missed_meanwhile(
    engine: Engine, admin_engine: Engine, settings: Settings, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The connection is killed and cannot come back until a task has been submitted, so
    that task's notification is certainly lost; only the check after reconnecting finds it."""
    allowed = threading.Event()
    allowed.set()
    real_connect = ReadyListener._connect

    def gated(self: ReadyListener) -> Any:
        if not allowed.is_set():
            raise psycopg.OperationalError("unreachable (test)")
        return real_connect(self)

    monkeypatch.setattr(ReadyListener, "_connect", gated)
    with workers(engine, settings, poll_interval_seconds=LONG_POLL) as (worker,):
        (pid,) = wait_for(lambda: listener_pids(admin_engine), timeout=10)
        time.sleep(0.5)
        allowed.clear()
        with admin_engine.begin() as conn:
            conn.execute(text("SELECT pg_terminate_backend(:p)"), {"p": pid})
        wait_for(lambda: not listener_pids(admin_engine), timeout=5)
        missed = submit(engine)
        time.sleep(1.5)
        assert run_status(engine, missed) == "running", "nothing should have woken the worker"
        allowed.set()
        wait_for(lambda: run_status(engine, missed) == "succeeded", timeout=10)
        (new_pid,) = wait_for(lambda: listener_pids(admin_engine), timeout=5)
        assert new_pid != pid
        assert worker._listener._thread.is_alive()

        after = submit(engine)  # and notifications work again
        wait_for(lambda: run_status(engine, after) == "succeeded", timeout=FAST * 2)
        assert seconds_to_start(engine, after, "n") < FAST


def test_unreachable_listener_backs_off_and_does_not_spin(
    engine: Engine, settings: Settings, monkeypatch: pytest.MonkeyPatch
) -> None:
    from relayflow.worker import main

    connects: list[float] = []
    claims: list[float] = []
    real_claim = main.claim_next

    def refuse(self: ReadyListener) -> Any:
        connects.append(time.monotonic())
        raise psycopg.OperationalError("unreachable (test)")

    def counted(*a: Any, **kw: Any) -> Any:
        claims.append(time.monotonic())
        return real_claim(*a, **kw)

    monkeypatch.setattr(ReadyListener, "_connect", refuse)
    monkeypatch.setattr(main, "claim_next", counted)
    with workers(engine, settings, poll_interval_seconds=LONG_POLL):
        time.sleep(4)
    assert 2 <= len(connects) <= 5  # 0, 0.5, 1.5, 3.5 s
    assert len(claims) <= 2


# ----------------------------------------------------------------- delayed retries


def test_claim_reports_when_the_next_retry_is_due(engine: Engine) -> None:
    assert claim_next(engine, worker_id="t", lease_seconds=30).next_due_in is None
    submit(engine, "test-chain")
    a = claim(engine)
    fail_attempt(engine, attempt_id=a.attempt_id, lease_token=a.lease_token, error="x")
    result = claim_next(engine, worker_id="t", lease_seconds=30)
    assert result.task is None
    assert result.next_due_in is not None and 0 < result.next_due_in <= 1.0
    other = claim_next(engine, worker_id="t", lease_seconds=30, task_types=["demo.noop"])
    assert other.next_due_in is None  # not a task this worker could run


def test_delayed_retry_starts_when_due_not_at_the_next_poll(
    engine: Engine, admin_engine: Engine, settings: Settings
) -> None:
    with workers(engine, settings, poll_interval_seconds=LONG_POLL):
        wait_for(lambda: listener_pids(admin_engine), timeout=10)
        run_id = submit(engine, "test-fail")
        wait_for(lambda: run_status(engine, run_id) == "failed", timeout=10)
    first, second = attempts_for(engine, run_id, "bad")
    assert (second["started_at"] - first["finished_at"]).total_seconds() >= 0.05  # not early
    assert 0 <= seconds_to_start(engine, run_id, "bad", attempt=2) < FAST


# ----------------------------------------------------------------- competition


def test_many_woken_workers_run_one_task_once(
    engine: Engine, admin_engine: Engine, settings: Settings
) -> None:
    with workers(engine, settings, n=4, poll_interval_seconds=LONG_POLL):
        wait_for(lambda: len(listener_pids(admin_engine)) == 4, timeout=15)
        time.sleep(0.5)
        for _ in range(10):
            run_id = submit(engine)
            wait_for(
                lambda r=run_id: run_status(engine, r) == "succeeded",
                timeout=FAST * 2,
                interval=0.02,
            )
            assert [a["status"] for a in attempts_for(engine, run_id, "n")] == ["succeeded"]
