"""Worker process: claim, execute, heartbeat, report. See docs/architecture.md section 7.

Threads in one worker process:
  * main thread  - claim loop; claims only while a slot is free (bounded concurrency)
  * slot threads - one per in-flight task (ThreadPoolExecutor, `concurrency` threads)
  * heartbeat    - renews leases for all in-flight attempts, relays cancellation,
                   enforces timeouts, and detects lost ownership
  * listener     - LISTENs on its own connection and wakes the claim loop (spec 6.11)
Each database call checks out its own pooled connection for one short transaction.
No transaction is open while a handler runs.
"""

from __future__ import annotations

import contextlib
import logging
import os
import signal
import socket
import threading
import time
import uuid
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from typing import Any

from sqlalchemy import Connection, Engine, text
from sqlalchemy.exc import DBAPIError, IntegrityError

from relayflow import faults
from relayflow.config import Settings
from relayflow.engine import (
    ClaimedTask,
    cancel_attempt,
    claim_next,
    complete_attempt,
    fail_attempt,
    heartbeat,
    release_attempt,
)
from relayflow.engine.errors import ValidationFailed
from relayflow.engine.workers import register_worker, try_lock_resource, worker_heartbeat
from relayflow.tasks.registry import (
    HandlerResult,
    PermanentTaskError,
    TaskCancelled,
    TaskContext,
    TaskTimedOut,
    executable_types,
    get_handler,
    run_shutdown_hooks,
)
from relayflow.worker.listener import ReadyListener

log = logging.getLogger("relayflow.worker")

_MAX_BACKOFF_S = 5.0
# Longest uninterrupted wait: a signal handler only sets the stop flag (waking the loop from
# a handler could deadlock on the event's own lock), so the loop looks at it this often.
_WAIT_SLICE_S = 0.25


@dataclass
class InFlight:
    claimed: ClaimedTask
    ctx: TaskContext
    # Monotonic time at which the last successful lease renewal *started*. Because PostgreSQL
    # computed the lease from its own now() *after* this instant, this is a conservative base.
    renewed_at: float
    reported: bool = False
    lock: threading.Lock = field(default_factory=threading.Lock)

    def take_report(self) -> bool:
        """Exactly one party (handler thread, timeout watchdog, shutdown) may report."""
        with self.lock:
            if self.reported:
                return False
            self.reported = True
            return True


class ResourceBusy(RuntimeError):
    """Another live worker already holds one of this worker's resources (spec 1.3)."""


class Worker:
    def __init__(self, settings: Settings, engine: Engine) -> None:
        self.settings = settings
        self.engine = engine
        self.name = settings.worker_name
        self.id = f"{self.name}:{socket.gethostname()}:{os.getpid()}:{uuid.uuid4().hex[:8]}"
        self.stop_event = threading.Event()
        self.releasing = threading.Event()
        self._inflight: dict[uuid.UUID, InFlight] = {}
        self._lock = threading.Lock()
        self._pool = ThreadPoolExecutor(
            max_workers=settings.worker_concurrency, thread_name_prefix="slot"
        )
        self._heartbeat_thread = threading.Thread(
            target=self._heartbeat_loop, name="heartbeat", daemon=True
        )
        # Local fail-safe margin: give up ownership a little before the database would.
        self._margin = min(settings.heartbeat_seconds, settings.lease_seconds * 0.25)
        # Claim only what this process can run. A type declared for a specialised worker
        # (RELAYFLOW_DECLARED_TASK_TYPES) is left queued for that worker instead of being
        # claimed here and failed as unsupported.
        self.task_types = sorted(_claimable_types(settings))
        # Spec 1.3: exclusive resources (e.g. one GPU) held through PostgreSQL advisory locks
        # on a dedicated connection. Claims of resource-tagged tasks happen only while held.
        self.resources = settings.worker_resource_list
        self._resource_conn: Connection | None = None
        self._resources_held = threading.Event()
        # The group (e.g. model) of the last claimed task; claims prefer it (spec 1.3).
        self._last_group: str | None = None
        # Set by the listener when there may be work; cleared by the claim loop before a claim.
        self._wake = threading.Event()
        self._listener = ReadyListener(engine, self._wake.set, self.stop_event)

    # ------------------------------------------------------------------ lifecycle

    def in_flight(self) -> int:
        with self._lock:
            return len(self._inflight)

    def _acquire_resources(self, *, startup: bool) -> bool:
        """Take every resource lock on a fresh connection. At startup a busy resource is fatal
        (two workers must not share a GPU); later (after a lost connection) it is retried."""
        if not self.resources:
            self._resources_held.set()
            return True
        self._drop_resource_conn()
        conn = self.engine.connect()
        # Session-level advisory locks live as long as the physical connection. Detach it
        # from the pool so closing it really ends the session (a pooled connection would
        # keep the lock, and another worker in this process could re-enter it).
        conn.detach()
        try:
            busy = [r for r in self.resources if not try_lock_resource(conn, r)]
            conn.commit()
        except BaseException:
            conn.close()
            raise
        if busy:
            conn.close()
            if startup:
                raise ResourceBusy(f"resources already held by another worker: {busy}")
            log.warning("resources %s still held elsewhere; not claiming them yet", busy)
            return False
        self._resource_conn = conn
        self._resources_held.set()
        self._wake.set()  # tasks tagged with these resources are claimable (again)
        return True

    def _drop_resource_conn(self) -> None:
        self._resources_held.clear()
        if self._resource_conn is not None:
            with contextlib.suppress(Exception):
                self._resource_conn.execute(text("SELECT pg_advisory_unlock_all()"))
            with contextlib.suppress(Exception):
                self._resource_conn.close()
            self._resource_conn = None

    def _check_resources(self) -> None:
        """Called from the heartbeat thread: verify the lock connection is alive."""
        if not self.resources:
            return
        if self._resource_conn is not None:
            try:
                self._resource_conn.execute(text("SELECT 1"))
                self._resource_conn.commit()
                return
            except DBAPIError:
                log.warning("lost the resource-lock connection; pausing resource claims")
                self._drop_resource_conn()
        with contextlib.suppress(DBAPIError):
            self._acquire_resources(startup=False)

    def run(self) -> None:
        self._acquire_resources(startup=True)
        self._retry_db(
            "register worker",
            lambda: register_worker(
                self.engine,
                worker_id=self.id,
                name=self.name,
                hostname=socket.gethostname(),
                pid=os.getpid(),
                concurrency=self.settings.worker_concurrency,
                resources=self.resources,
            ),
        )
        log.info(
            "worker %s started (concurrency=%d lease=%.1fs heartbeat=%.1fs types=%s resources=%s)",
            self.id,
            self.settings.worker_concurrency,
            self.settings.lease_seconds,
            self.settings.heartbeat_seconds,
            ",".join(self.task_types),
            ",".join(self.resources) or "-",
        )
        self._heartbeat_thread.start()
        self._listener.start()
        try:
            self._claim_loop()
        finally:
            self._shutdown()

    def request_stop(self, *_: Any) -> None:
        if not self.stop_event.is_set():
            log.info(
                "stop requested; finishing in-flight work (grace %.1fs)",
                self.settings.shutdown_grace_seconds,
            )
        self.stop_event.set()

    def _retry_db(self, what: str, fn: Callable[[], Any]) -> Any:
        delay = 0.5
        while not self.stop_event.is_set():
            try:
                return fn()
            except DBAPIError as exc:
                log.warning(
                    "%s failed (database unavailable?): %s; retrying in %.1fs",
                    what,
                    type(exc.orig).__name__ if exc.orig else exc,
                    delay,
                )
                self.stop_event.wait(delay)
                delay = min(delay * 2, 5.0)
        return None

    # ------------------------------------------------------------------ claiming

    def _wait_for_work(self, seconds: float) -> None:
        """Wait until woken, stopped, or `seconds` have passed (the polling fallback)."""
        deadline = time.monotonic() + seconds
        while not self.stop_event.is_set():
            remaining = deadline - time.monotonic()
            if remaining <= 0 or self._wake.wait(min(remaining, _WAIT_SLICE_S)):
                return

    def _claim_loop(self) -> None:
        poll = self.settings.poll_interval_seconds
        backoff = min(poll, _MAX_BACKOFF_S)
        while not self.stop_event.is_set():
            if self.in_flight() >= self.settings.worker_concurrency:
                self.stop_event.wait(0.02)  # all slots busy: bounded in-flight work
                continue
            # Cleared before the claim, never after: a notification that arrives from here on
            # ends the wait below, and work committed earlier is visible to this claim.
            self._wake.clear()
            started = time.monotonic()
            try:
                result = claim_next(
                    self.engine,
                    worker_id=self.id,
                    lease_seconds=self.settings.lease_seconds,
                    task_types=self.task_types,
                    resources=self.resources if self._resources_held.is_set() else (),
                    prefer_group=self._last_group,
                    group_hold_seconds=self.settings.worker_group_hold_seconds,
                )
            except DBAPIError as exc:
                log.warning(
                    "claim failed (database unavailable?): %s; backing off %.1fs",
                    type(exc.orig).__name__ if exc.orig else exc,
                    backoff,
                )
                self._wait_for_work(backoff)  # cut short when the listener has reconnected
                backoff = min(backoff * 2, _MAX_BACKOFF_S)
                continue
            backoff = min(poll, _MAX_BACKOFF_S)
            if result.task is None:
                due = result.next_due_in
                self._wait_for_work(poll if due is None else min(poll, max(due, 0.001)))
                continue
            self._start(result.task, started)

    def _start(self, claimed: ClaimedTask, renewed_at: float) -> None:
        ctx = TaskContext(
            run_id=claimed.run_id,
            task_key=claimed.task_key,
            attempt_number=claimed.attempt_number,
            deadline=renewed_at + claimed.timeout_seconds,
            notify_url=self.settings.notify_url,
            fault_injection_enabled=self.settings.enable_fault_injection,
            resource=claimed.resource,
            group=claimed.group,
            worker_id=self.id,
            db=self.engine,
        )
        if claimed.group is not None:
            self._last_group = claimed.group
        entry = InFlight(claimed=claimed, ctx=ctx, renewed_at=renewed_at)
        with self._lock:
            self._inflight[claimed.attempt_id] = entry
        log.info(
            "claimed %s/%s attempt %d (%s)",
            claimed.run_id,
            claimed.task_key,
            claimed.attempt_number,
            claimed.task_type,
        )
        self._pool.submit(self._execute, entry)

    # ------------------------------------------------------------------ execution

    def _execute(self, entry: InFlight) -> None:
        claimed, ctx = entry.claimed, entry.ctx
        try:
            try:
                handler = get_handler(claimed.task_type)
                faults.before_handler(ctx, claimed.input)
                output = handler(ctx, claimed.input)
            except TaskTimedOut as exc:
                self._fail(entry, "timed out", str(exc), kind="timed_out")
            except TaskCancelled as exc:
                self._report_stopped(entry, str(exc))
            except PermanentTaskError as exc:
                self._fail(
                    entry, "failed permanently", f"PermanentTaskError: {exc}", retryable=False
                )
            except Exception as exc:
                log.debug("handler error", exc_info=True)
                self._fail(entry, "failed", f"{type(exc).__name__}: {exc}")
            else:
                faults.crash_after_handler(ctx, claimed.input)  # no-op unless injected
                self._report_success(entry, output)
        finally:
            with self._lock:
                self._inflight.pop(claimed.attempt_id, None)

    def _fail(
        self,
        entry: InFlight,
        outcome: str,
        error: str,
        *,
        retryable: bool = True,
        kind: str = "failed",
    ) -> None:
        claimed = entry.claimed
        self._report(
            entry,
            outcome,
            lambda: fail_attempt(
                self.engine,
                attempt_id=claimed.attempt_id,
                lease_token=claimed.lease_token,
                error=error,
                retryable=retryable,
                kind=kind,
            ),
        )

    def _report_success(self, entry: InFlight, output: Any) -> None:
        claimed = entry.claimed
        if entry.ctx.lost_event.is_set():
            # Spec 7.3: once ownership is presumed lost, discard the result. The scheduler
            # re-queues the task; at-least-once means it may run again.
            log.warning(
                "discarding result of %s/%s attempt %d: lease ownership lost",
                claimed.run_id,
                claimed.task_key,
                claimed.attempt_number,
            )
            entry.take_report()
            return
        hook = None
        if isinstance(output, HandlerResult):
            output, hook = output.output, output.on_complete
        if not isinstance(output, dict):
            output = {"value": output}
        try:
            self._report(
                entry,
                "succeeded",
                lambda: complete_attempt(
                    self.engine,
                    attempt_id=claimed.attempt_id,
                    lease_token=claimed.lease_token,
                    output=output,
                    on_complete=hook,
                ),
            )
        except ValidationFailed as exc:  # e.g. oversized output: the handler's fault
            entry.reported = False
            self._fail(entry, "failed (invalid output)", str(exc), retryable=False)
        except IntegrityError as exc:  # the side record broke a constraint: never retried
            entry.reported = False
            detail = str(exc.orig).splitlines()[0] if exc.orig else str(exc)
            self._fail(entry, "failed (constraint)", f"IntegrityError: {detail}", retryable=False)

    def _release(self, entry: InFlight, outcome: str) -> None:
        claimed = entry.claimed
        self._report(
            entry,
            outcome,
            lambda: release_attempt(
                self.engine, attempt_id=claimed.attempt_id, lease_token=claimed.lease_token
            ),
        )

    def _report_stopped(self, entry: InFlight, reason: str) -> None:
        claimed, ctx = entry.claimed, entry.ctx
        if ctx.lost_event.is_set():
            log.warning(
                "abandoning %s/%s attempt %d: lease ownership lost",
                claimed.run_id,
                claimed.task_key,
                claimed.attempt_number,
            )
            entry.take_report()
            return
        if self.releasing.is_set():
            self._release(entry, "released")
        else:
            self._report(
                entry,
                f"cancelled ({reason})",
                lambda: cancel_attempt(
                    self.engine, attempt_id=claimed.attempt_id, lease_token=claimed.lease_token
                ),
            )

    def _report(self, entry: InFlight, outcome: str, call: Callable[[], bool]) -> None:
        """Send one report. Retries through database outages until the local lease deadline;
        after that the database will consider the lease expired anyway, so give up."""
        claimed = entry.claimed
        if not entry.take_report():
            return
        delay = 0.2
        while True:
            try:
                accepted = call()
                break
            except DBAPIError as exc:
                if isinstance(exc, IntegrityError):
                    raise  # a constraint violation is not an outage; retrying cannot help
                if time.monotonic() > entry.renewed_at + self.settings.lease_seconds - self._margin:
                    log.warning(
                        "could not report %s/%s (%s) before the lease lapsed; the "
                        "scheduler will recover it",
                        claimed.run_id,
                        claimed.task_key,
                        exc,
                    )
                    return
                time.sleep(delay)
                delay = min(delay * 2, 2.0)
        if accepted:
            log.info(
                "%s/%s attempt %d %s",
                claimed.run_id,
                claimed.task_key,
                claimed.attempt_number,
                outcome,
            )
        else:
            log.warning(
                "stale report rejected for %s/%s attempt %d (%s): ownership expired or changed",
                claimed.run_id,
                claimed.task_key,
                claimed.attempt_number,
                outcome,
            )

    # ------------------------------------------------------------------ heartbeat

    def _heartbeat_loop(self) -> None:
        interval = self.settings.heartbeat_seconds
        while True:
            self._heartbeat_once()
            if self.stop_event.is_set() and self.in_flight() == 0:
                return
            time.sleep(interval)

    def _heartbeat_once(self) -> None:
        self._check_resources()
        now = time.monotonic()
        with self._lock:
            entries = [e for e in self._inflight.values() if not e.reported]
        # Cooperative timeouts: past the deadline, flag the handler and report timed_out.
        for entry in entries:
            if now >= entry.ctx.deadline and not entry.ctx.timeout_event.is_set():
                entry.ctx.timeout_event.set()
                claimed = entry.claimed
                timeout_error = f"timed out after {claimed.timeout_seconds:g}s (worker watchdog)"
                threading.Thread(
                    target=self._fail,
                    daemon=True,
                    args=(entry, "timed out (watchdog)", timeout_error),
                    kwargs={"kind": "timed_out"},
                ).start()
        live = [
            e for e in entries if not e.ctx.timeout_event.is_set() and not e.ctx.lost_event.is_set()
        ]
        try:
            results = heartbeat(
                self.engine,
                [(e.claimed.attempt_id, e.claimed.lease_token) for e in live],
                lease_seconds=self.settings.lease_seconds,
            )
            status = "stopping" if self.stop_event.is_set() else "active"
            worker_heartbeat(
                self.engine, worker_id=self.id, in_flight=self.in_flight(), status=status
            )
        except DBAPIError as exc:
            log.warning(
                "heartbeat failed (database unavailable?): %s",
                type(exc.orig).__name__ if exc.orig else exc,
            )
            for entry in live:
                if time.monotonic() > entry.renewed_at + self.settings.lease_seconds - self._margin:
                    # Conservative: assume the database already expired our lease.
                    log.warning(
                        "lease for %s/%s presumed lost; stopping the handler",
                        entry.claimed.run_id,
                        entry.claimed.task_key,
                    )
                    entry.ctx.lost_event.set()
            return
        for entry in live:
            result = results.get(entry.claimed.attempt_id)
            if result is None:
                continue
            if not result.owned:
                log.warning(
                    "lease for %s/%s attempt %d no longer owned; stopping the handler",
                    entry.claimed.run_id,
                    entry.claimed.task_key,
                    entry.claimed.attempt_number,
                )
                entry.ctx.lost_event.set()
                continue
            entry.renewed_at = now
            if result.cancel_requested and not entry.ctx.cancel_event.is_set():
                log.info(
                    "cancellation requested for %s/%s", entry.claimed.run_id, entry.claimed.task_key
                )
                entry.ctx.cancel_event.set()

    # ------------------------------------------------------------------ shutdown

    def _shutdown(self) -> None:
        deadline = time.monotonic() + self.settings.shutdown_grace_seconds
        while self.in_flight() and time.monotonic() < deadline:
            time.sleep(0.1)  # heartbeats continue while in-flight work finishes
        if self.in_flight():
            log.info("grace period over; releasing %d in-flight attempt(s)", self.in_flight())
            self.releasing.set()
            with self._lock:
                entries = list(self._inflight.values())
            for entry in entries:
                entry.ctx.cancel_event.set()
            release_deadline = time.monotonic() + 2.0
            while self.in_flight() and time.monotonic() < release_deadline:
                time.sleep(0.05)
            with self._lock:
                stuck = [e for e in self._inflight.values() if not e.reported]
            for entry in stuck:  # handler ignored cancellation: release on its behalf
                self._release(entry, "released (handler did not stop)")
        self._pool.shutdown(wait=False, cancel_futures=True)
        # Let the heartbeat thread exit first so it cannot overwrite the final status.
        self._heartbeat_thread.join(timeout=self.settings.heartbeat_seconds + 2)
        self._listener.join(timeout=2)
        try:
            worker_heartbeat(self.engine, worker_id=self.id, in_flight=0, status="stopped")
        except DBAPIError:
            log.warning("could not mark worker stopped (database unavailable)")
        run_shutdown_hooks()  # e.g. stop this worker's model server (spec 12.3)
        self._drop_resource_conn()
        log.info("worker %s stopped", self.id)


def _claimable_types(settings: Settings) -> frozenset[str]:
    executable = executable_types()
    wanted = settings.worker_task_type_set
    if not wanted:
        return executable
    missing = wanted - executable
    if missing:
        raise ValueError(
            f"RELAYFLOW_WORKER_TASK_TYPES names types with no handler here: {sorted(missing)}"
        )
    return wanted


def install_signal_handlers(worker: Worker) -> None:
    signal.signal(signal.SIGINT, worker.request_stop)
    signal.signal(signal.SIGTERM, worker.request_stop)
    if hasattr(signal, "SIGBREAK"):  # Windows: CTRL_BREAK_EVENT
        signal.signal(signal.SIGBREAK, worker.request_stop)
