"""Registry of the only code RelayFlow will execute.

Workflow definitions refer to task types by name; there is deliberately no way
to submit shell commands or code. Handlers receive a TaskContext for
cooperative cancellation and timeouts, and the task's materialized input.
"""

from __future__ import annotations

import importlib
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any
from uuid import UUID

if TYPE_CHECKING:
    from sqlalchemy import Engine

    from relayflow.engine.ops import CompletionHook


class PermanentTaskError(Exception):
    """Retrying cannot help (e.g. invalid document). Fails the task immediately."""


class TaskCancelled(Exception):
    """Raised by TaskContext.check() when the run was cancelled or ownership was lost."""


class TaskTimedOut(Exception):
    """Raised by TaskContext.check() when the task's deadline passed."""


@dataclass
class TaskContext:
    run_id: UUID
    task_key: str
    attempt_number: int
    deadline: float  # time.monotonic() value
    notify_url: str = "http://127.0.0.1:8100"
    fault_injection_enabled: bool = False
    # Spec 1.3: the claimed task's resource tag and group, the claiming worker, and a
    # database engine for handlers that must READ durable state (e.g. bench.score).
    # Handlers never change engine state themselves; durable writes go through
    # HandlerResult.on_complete, inside the completion transaction.
    resource: str | None = None
    group: str | None = None
    worker_id: str = ""
    db: Engine | None = None
    cancel_event: threading.Event = field(default_factory=threading.Event)
    timeout_event: threading.Event = field(default_factory=threading.Event)
    lost_event: threading.Event = field(default_factory=threading.Event)

    def deadline_remaining(self) -> float:
        return self.deadline - time.monotonic()

    def cancelled(self) -> bool:
        return self.cancel_event.is_set() or self.lost_event.is_set()

    def check(self) -> None:
        """Cooperative check point: raise if the handler should stop now."""
        if self.timeout_event.is_set() or time.monotonic() >= self.deadline:
            raise TaskTimedOut(f"task '{self.task_key}' exceeded its timeout")
        if self.lost_event.is_set():
            raise TaskCancelled("lease ownership lost")
        if self.cancel_event.is_set():
            raise TaskCancelled("run cancellation requested")

    def sleep(self, seconds: float) -> None:
        """Sleep in small slices, checking for cancellation and timeout."""
        end = time.monotonic() + seconds
        while True:
            self.check()
            remaining = end - time.monotonic()
            if remaining <= 0:
                return
            self.cancel_event.wait(min(remaining, 0.05))


@dataclass(frozen=True)
class HandlerResult:
    """A handler's output plus an optional write committed atomically with its success."""

    output: dict[str, Any]
    on_complete: CompletionHook | None = None


Handler = Callable[[TaskContext, dict[str, Any]], "dict[str, Any] | HandlerResult"]

_REGISTRY: dict[str, Handler] = {}
_SHUTDOWN_HOOKS: list[Callable[[], None]] = []


def register_shutdown_hook(fn: Callable[[], None]) -> None:
    """Called once when a worker stops gracefully (e.g. to stop a model server)."""
    if fn not in _SHUTDOWN_HOOKS:
        _SHUTDOWN_HOOKS.append(fn)


def run_shutdown_hooks() -> None:
    for fn in list(_SHUTDOWN_HOOKS):
        try:
            fn()
        except Exception:
            import logging

            logging.getLogger("relayflow.worker").warning("shutdown hook failed", exc_info=True)


def task_type(name: str) -> Callable[[Handler], Handler]:
    def decorator(fn: Handler) -> Handler:
        if name in _REGISTRY:
            raise ValueError(f"task type {name!r} registered twice")
        _REGISTRY[name] = fn
        return fn

    return decorator


_plugins_loaded = False


def _load_builtin() -> None:
    # Importing the modules registers their handlers.
    from relayflow.bench import tasks as _bench  # noqa: F401
    from relayflow.tasks import demo, document, notify  # noqa: F401

    _load_plugins()


def _load_plugins() -> None:
    """Import the operator-configured handler modules (RELAYFLOW_TASK_MODULES).

    The list comes from this process's environment, never from a request, so the
    "only registered code runs" rule still holds: a plugin is code the operator
    installed into this worker's environment. A module that cannot be imported is a
    configuration error and fails loudly rather than leaving a worker that silently
    cannot run what it was started for.
    """
    global _plugins_loaded
    if _plugins_loaded:
        return
    _plugins_loaded = True
    from relayflow.config import get_settings

    for module in get_settings().task_module_list:
        importlib.import_module(module)


def get_handler(name: str) -> Handler:
    _load_builtin()
    try:
        return _REGISTRY[name]
    except KeyError:
        raise PermanentTaskError(f"unsupported task type {name!r}") from None


def executable_types() -> frozenset[str]:
    """Task types this process has a handler for. Workers claim only these."""
    _load_builtin()
    return frozenset(_REGISTRY)


def registered_types() -> frozenset[str]:
    """Task types a workflow definition may name: executable here, or declared
    (RELAYFLOW_DECLARED_TASK_TYPES) as executed by a specialised worker elsewhere.
    The API never executes tasks, so it needs only the names."""
    from relayflow.config import get_settings

    return executable_types() | get_settings().declared_task_type_set
