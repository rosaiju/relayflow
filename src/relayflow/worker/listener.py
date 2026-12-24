"""Wake-up listener: turns PostgreSQL notifications into "look for work now" (spec 6.11, 7.1).

One thread with one dedicated connection outside the pool. A notification is only a hint:
the worker keeps polling, so anything this thread misses costs delay, never a task.
"""

from __future__ import annotations

import logging
import threading
import time
from collections.abc import Callable

import psycopg
from psycopg import sql
from sqlalchemy import Engine

from relayflow.engine import READY_CHANNEL

log = logging.getLogger("relayflow.worker.listener")

APPLICATION_NAME = "relayflow-listener"
_CHECK_STOP_S = 0.5  # how often the blocked listener looks at the stop flag
_BACKOFF_MIN_S = 0.5
_BACKOFF_MAX_S = 5.0
_STABLE_S = 10.0  # a connection that lived this long resets the backoff


class ReadyListener:
    """Calls `on_ready` for every notification and after every (re)connect."""

    def __init__(
        self, engine: Engine, on_ready: Callable[[], None], stop_event: threading.Event
    ) -> None:
        self._engine = engine
        self._on_ready = on_ready
        self._stop = stop_event
        self._thread = threading.Thread(target=self._run, name="listener", daemon=True)

    def start(self) -> None:
        self._thread.start()

    def join(self, timeout: float) -> None:
        if self._thread.ident is not None:  # never started: nothing to wait for
            self._thread.join(timeout)

    def _connect(self) -> psycopg.Connection:
        _, params = self._engine.dialect.create_connect_args(self._engine.url)
        # Keepalives notice a peer that vanished without closing the connection.
        options = {
            "connect_timeout": 5,
            "keepalives_idle": 10,
            "keepalives_interval": 5,
            "keepalives_count": 3,
            **params,
            "application_name": APPLICATION_NAME,
        }
        return psycopg.connect(autocommit=True, **options)

    def _run(self) -> None:
        backoff = _BACKOFF_MIN_S
        while not self._stop.is_set():
            listening_since: float | None = None
            try:
                with self._connect() as conn:
                    conn.execute(sql.SQL("LISTEN {}").format(sql.Identifier(READY_CHANNEL)))
                    listening_since = time.monotonic()
                    log.info("listening for ready tasks")
                    self._on_ready()  # whatever was sent before LISTEN was lost: look now
                    while not self._stop.is_set():
                        for _ in conn.notifies(timeout=_CHECK_STOP_S, stop_after=1):
                            self._on_ready()
            except (psycopg.Error, OSError) as exc:
                if self._stop.is_set():
                    return
                if listening_since and time.monotonic() - listening_since >= _STABLE_S:
                    backoff = _BACKOFF_MIN_S
                log.warning(
                    "listener connection lost (%s); polling continues, reconnecting in %.1fs",
                    type(exc).__name__,
                    backoff,
                )
                self._stop.wait(backoff)
                backoff = min(backoff * 2, _BACKOFF_MAX_S)
