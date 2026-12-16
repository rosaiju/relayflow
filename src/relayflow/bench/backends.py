"""Model backends and the per-resource model host.

A backend serves one model at a time on one resource (GPU). The worker process keeps one
ModelHost per resource: every slot that runs a generation step for that resource shares
the loaded model, and switching to another model waits until no slot is using the current
one, so two models are never loaded on one GPU by RelayFlow at the same time.

Built-in backend: "fake" (relayflow.bench.fake_model), for local tests. Real backends
(e.g. llama.cpp with the research harness) register from a plugin module named in
RELAYFLOW_TASK_MODULES with @backend("name").
"""

from __future__ import annotations

import threading
import time
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Any, Protocol

from relayflow.bench.data import Item
from relayflow.definitions import canonical_json
from relayflow.tasks.registry import PermanentTaskError, TaskContext


class BackendBroken(RuntimeError):
    """The loaded model can no longer serve (crashed server, CUDA out of memory, ...).
    Retryable: the step is retried and the model is reloaded first."""


class ModelOutOfMemory(BackendBroken):
    pass


@dataclass(frozen=True)
class LoadInfo:
    model: str
    seconds: float
    detail: dict[str, Any]


class Backend(Protocol):
    def load(self, ctx: TaskContext, model: str, model_options: dict[str, Any]) -> LoadInfo: ...

    def generate(self, ctx: TaskContext, item: Item, *, seed: int) -> dict[str, Any]:
        """Return the raw record: must contain 'final_text' (str) and may contain
        'reasoning_text', token counts and timings. JSON-serializable."""
        ...

    def alive(self) -> bool: ...

    def unload(self) -> None: ...


BackendFactory = Callable[[dict[str, Any], str], Backend]  # (options, resource)
_BACKENDS: dict[str, BackendFactory] = {}


def backend(name: str) -> Callable[[BackendFactory], BackendFactory]:
    def decorator(factory: BackendFactory) -> BackendFactory:
        if name in _BACKENDS:
            raise ValueError(f"backend {name!r} registered twice")
        _BACKENDS[name] = factory
        return factory

    return decorator


def make_backend(name: str, options: dict[str, Any], resource: str) -> Backend:
    from relayflow.bench import fake_model  # noqa: F401  (registers "fake")

    try:
        factory = _BACKENDS[name]
    except KeyError:
        raise PermanentTaskError(f"unknown backend {name!r} on this worker") from None
    return factory(options, resource)


class ModelHost:
    """Shares one loaded model among a worker's slots for one resource."""

    def __init__(self, resource: str) -> None:
        self.resource = resource
        self._cond = threading.Condition()
        self._key: tuple[str, str, str] | None = None
        self._backend: Backend | None = None
        self._users = 0
        self._loading = False
        self._broken = False
        self.loads = 0

    @contextmanager
    def use(
        self,
        ctx: TaskContext,
        backend_name: str,
        backend_options: dict[str, Any],
        model: str,
        model_options: dict[str, Any],
        on_load: Callable[[LoadInfo], None] | None = None,
    ) -> Iterator[Backend]:
        key = (backend_name, canonical_json(backend_options), model)
        must_load = False
        old: Backend | None = None
        with self._cond:
            while True:
                ctx.check()
                current_ok = (
                    self._key == key
                    and not self._broken
                    and self._backend is not None
                    and self._backend.alive()
                )
                if not self._loading and current_ok:
                    self._users += 1
                    break
                if not self._loading and self._users == 0:
                    self._loading, must_load = True, True
                    old = self._backend
                    self._backend, self._key = None, None
                    break
                self._cond.wait(0.2)
        if must_load:
            try:
                if old is not None:
                    old.unload()
                new = make_backend(backend_name, backend_options, self.resource)
                info = new.load(ctx, model, model_options)
            except BaseException:
                with self._cond:
                    self._loading = False
                    self._cond.notify_all()
                raise
            with self._cond:
                self._backend, self._key, self._broken = new, key, False
                self._loading = False
                self._users += 1
                self.loads += 1
                self._cond.notify_all()
            if on_load is not None:
                on_load(info)
        assert self._backend is not None
        try:
            yield self._backend
        except BackendBroken:
            with self._cond:
                self._broken = True
            raise
        finally:
            with self._cond:
                self._users -= 1
                self._cond.notify_all()

    @contextmanager
    def exclusive(self, ctx: TaskContext) -> Iterator[None]:
        """Unload the current model and keep the resource free while the block runs: no
        slot can load or use a model until it ends (e.g. a scorer whose judges need this
        GPU). Waits until no slot is using the current model."""
        with self._cond:
            while True:
                ctx.check()
                if not self._loading and self._users == 0:
                    self._loading = True
                    old, self._backend, self._key = self._backend, None, None
                    break
                self._cond.wait(0.2)
        try:
            if old is not None:
                old.unload()
            yield
        finally:
            with self._cond:
                self._loading = False
                self._cond.notify_all()

    def shutdown(self) -> None:
        with self._cond:
            deadline = time.monotonic() + 30
            while self._users and time.monotonic() < deadline:
                self._cond.wait(0.2)
            if self._backend is not None:
                self._backend.unload()
            self._backend, self._key = None, None


_hosts: dict[str, ModelHost] = {}
_hosts_lock = threading.Lock()


def host_for(resource: str) -> ModelHost:
    with _hosts_lock:
        if resource not in _hosts:
            _hosts[resource] = ModelHost(resource)
        return _hosts[resource]


def shutdown_all() -> None:
    with _hosts_lock:
        hosts = list(_hosts.values())
        _hosts.clear()
    for host in hosts:
        host.shutdown()
