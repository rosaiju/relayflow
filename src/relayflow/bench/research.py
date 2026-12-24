"""Backend and scorer "research": the research harness on the GPU host (spec 12, 1.4).

Opt-in: import this module on the worker (RELAYFLOW_TASK_MODULES=relayflow.bench.research)
and configure where the research project lives on that host:

  RELAYFLOW_RESEARCH_PYTHON    the research project's own interpreter (its venv)
  RELAYFLOW_RESEARCH_CODE_DIR  the directory with its panel runner modules
  RELAYFLOW_RESEARCH_WORK_DIR  where server logs, GPU telemetry and judge outputs go

The research code is not copied into RelayFlow and not imported into the worker: each
backend instance starts `research_bridge.py` under RELAYFLOW_RESEARCH_PYTHON, which
imports the research modules from RELAYFLOW_RESEARCH_CODE_DIR and calls them unchanged
(server arguments, chat template, seeds, budgets, loop detector, infrastructure retries,
scorers and judges all come from there). RelayFlow adds durability: one task per
question, each answer stored once, and retries when a process dies.

Backend options (in the spec): port (llama-server port, default 8191), verify_gguf
(SHA-256 of the GGUF at every load, default true), expected ({subset_sha256,
items_sha256, registry_sha256}: refuse to run if the frozen files differ).
Scorer options: gpu_resource (default "gpu0"): the judges run on that GPU, so the score
step must run in the worker that holds it; that resource's model is unloaded and the
resource kept free while judging. judge (default true).

The seed RelayFlow passes to Backend.generate is not used: the research runner derives
each question's seed with its own frozen rule, and the stored record carries that seed.
"""

from __future__ import annotations

import contextlib
import json
import os
import queue
import signal
import subprocess
import sys
import threading
import time
from datetime import UTC, datetime
from pathlib import Path
from typing import IO, Any

from relayflow.bench import backends, procs
from relayflow.bench.backends import BackendBroken, LoadInfo, backend
from relayflow.bench.data import Item
from relayflow.bench.scorers import scorer
from relayflow.config import Settings, get_settings
from relayflow.tasks.registry import PermanentTaskError, TaskContext

BRIDGE = Path(__file__).with_name("research_bridge.py")
DEFAULT_PORT = 8191
_POLL_S = 0.5


class BridgeFailed(BackendBroken):
    """The bridge process died or answered with an error (retryable)."""


def research_config(settings: Settings | None = None) -> tuple[Path, Path, Path]:
    s = settings or get_settings()
    missing = [
        name
        for name, value in (
            ("RELAYFLOW_RESEARCH_PYTHON", s.research_python),
            ("RELAYFLOW_RESEARCH_CODE_DIR", s.research_code_dir),
            ("RELAYFLOW_RESEARCH_WORK_DIR", s.research_work_dir),
        )
        if not value
    ]
    if missing:
        raise PermanentTaskError(f"research backend not configured on this worker: {missing}")
    return Path(s.research_python), Path(s.research_code_dir), Path(s.research_work_dir)


def _stamp() -> str:
    return datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")


class BridgeClient:
    """One bridge process (and the llama-server it starts) in its own process group.

    If this worker is hard-killed, the bridge sees its stdin close and kills itself and
    everything it started. If both are killed, the next bridge of this deployment stops what
    is left before it starts (`orphans_reaped`), so no orphan keeps the GPU."""

    def __init__(self, port: int, log_path: Path, settings: Settings | None = None) -> None:
        python, code_dir, self._work = research_config(settings)
        self.orphans_reaped = procs.reap_orphans(self._work)
        self._marker = procs.new_marker(self._work)
        log_path.parent.mkdir(parents=True, exist_ok=True)
        self._log: IO[bytes] = log_path.open("ab")
        self.proc = subprocess.Popen(
            [str(python), "-I", str(BRIDGE), "--code-dir", str(code_dir), "--port", str(port)],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=self._log,
            cwd="/tmp",
            env={**os.environ, procs.MARKER: str(self._marker)},
            start_new_session=True,  # killpg ends the bridge and its llama-server together
        )
        self._replies: queue.Queue[dict[str, Any] | None] = queue.Queue()
        threading.Thread(target=self._read, daemon=True).start()
        first = self._wait(None, 300)
        if not first.get("ok"):
            self.kill()
            raise PermanentTaskError(f"research bridge failed to start: {first.get('error')}")

    def _read(self) -> None:
        assert self.proc.stdout is not None
        for line in self.proc.stdout:
            try:
                self._replies.put(json.loads(line))
            except ValueError:
                continue
        self._replies.put(None)  # end of stream: the bridge exited

    def _wait(self, ctx: TaskContext | None, timeout_s: float | None) -> dict[str, Any]:
        end = None if timeout_s is None else time.monotonic() + timeout_s
        while True:
            if ctx is not None:
                try:
                    ctx.check()
                except BaseException:
                    self.kill()  # a cancelled or timed-out step must not keep the GPU busy
                    raise
            try:
                msg = self._replies.get(timeout=_POLL_S)
            except queue.Empty:
                if end is not None and time.monotonic() > end:
                    self.kill()
                    raise BridgeFailed(f"research bridge gave no answer in {timeout_s}s") from None
                continue
            if msg is None:
                code = self.proc.wait(timeout=30)
                self.kill()  # it may have left its llama-server behind
                raise BridgeFailed(f"research bridge exited with code {code}")
            return msg

    def call(
        self, op: str, ctx: TaskContext | None = None, timeout_s: float | None = None, **args: Any
    ) -> Any:
        if self.proc.poll() is not None:
            raise BridgeFailed(f"research bridge is not running (exit {self.proc.returncode})")
        assert self.proc.stdin is not None
        try:
            self.proc.stdin.write((json.dumps({"op": op, **args}) + "\n").encode())
            self.proc.stdin.flush()
        except OSError as exc:
            raise BridgeFailed(f"research bridge is not accepting requests: {exc!r}") from None
        msg = self._wait(ctx, timeout_s)
        if msg.get("ok"):
            return msg.get("result")
        kind, error = msg.get("kind"), msg.get("error")
        if kind in ("model", "gguf", "item", "protocol"):
            raise PermanentTaskError(f"research {op}: {error}")
        raise BridgeFailed(f"research {op} failed ({kind}): {error}")

    def alive(self) -> bool:
        return self.proc.poll() is None

    def close(self, timeout_s: float = 120) -> None:
        if self.proc.poll() is None:
            with contextlib.suppress(BackendBroken):
                self.call("exit", timeout_s=timeout_s)
            with contextlib.suppress(subprocess.TimeoutExpired):
                self.proc.wait(timeout=30)
        self.kill()

    def kill(self) -> None:
        if self.proc.poll() is None:
            if sys.platform == "win32":
                self.proc.kill()
            else:
                with contextlib.suppress(ProcessLookupError):
                    os.killpg(self.proc.pid, signal.SIGKILL)
            self.proc.wait(timeout=30)
        # Also when the bridge was already gone (its group id must not be used then: the pid
        # may have been reused), and for a child that left the process group.
        procs.kill_bridge(self._work, self._marker.bridge_id)
        if not self._log.closed:
            self._log.close()


class ResearchBackend:
    """One loaded research model: a bridge with its llama-server."""

    def __init__(self, options: dict[str, Any], resource: str) -> None:
        self.options = options
        self.resource = resource
        self.port = int(options.get("port", DEFAULT_PORT))
        self.client: BridgeClient | None = None
        self.model: str | None = None

    def load(self, ctx: TaskContext, model: str, model_options: dict[str, Any]) -> LoadInfo:
        _, _, work = research_config()
        out = work / str(ctx.run_id) / f"gen-{self.resource}-{_stamp()}"
        t0 = time.monotonic()
        self.client = BridgeClient(self.port, out / "bridge.log")
        hello = self.client.call("hello", ctx, timeout_s=300, model=model)
        expected = self.options.get("expected") or {}
        wrong = {k: hello.get(k) for k, v in expected.items() if hello.get(k) != v}
        if wrong:
            self.client.close()
            raise PermanentTaskError(f"research files differ from the spec: {wrong}")
        loaded = self.client.call(
            "load",
            ctx,
            timeout_s=3600,
            model=model,
            out=str(out),
            verify_gguf=bool(self.options.get("verify_gguf", True)),
        )
        self.model = model
        detail = {
            "work_dir": str(out),
            "research": hello,
            "server": loaded,
            "orphans_reaped": self.client.orphans_reaped,
        }
        return LoadInfo(model=model, seconds=round(time.monotonic() - t0, 2), detail=detail)

    def generate(self, ctx: TaskContext, item: Item, *, seed: int) -> dict[str, Any]:
        if self.client is None:
            raise BackendBroken("research backend not loaded")
        rec: dict[str, Any] = self.client.call(
            "generate", ctx, model=self.model, item_id=item.item_id, benchmark=item.benchmark
        )
        return rec

    def alive(self) -> bool:
        if self.client is None or not self.client.alive():
            return False
        try:
            return bool(self.client.call("alive", timeout_s=60))
        except BackendBroken:
            return False

    def unload(self) -> None:
        if self.client is not None:
            self.client.close()
        self.client = None


@backend("research")
def _make_research_backend(options: dict[str, Any], resource: str) -> ResearchBackend:
    return ResearchBackend(options, resource)


@scorer("research")
def research_scorer(
    results: list[dict[str, Any]], options: dict[str, Any], ctx: TaskContext
) -> list[dict[str, Any]]:
    """The panel's scoring (status precedence, deterministic scorers, code sandbox) and
    both judges, through the bridge. Returns the panel's row as each score's detail."""
    settings = get_settings()
    _, _, work = research_config(settings)
    gpu = str(options.get("gpu_resource", "gpu0"))
    judge = bool(options.get("judge", True))
    if judge and gpu not in settings.worker_resource_list:
        raise PermanentTaskError(
            f"the research judges run on {gpu}: run the score step in the worker holding {gpu}"
        )
    records: dict[str, list[dict[str, Any]]] = {}
    for r in results:
        records.setdefault(r["model"], []).append(r["raw"])
    # One directory per attempt: a killed attempt may leave a half-written judge file.
    out = work / str(ctx.run_id) / f"score-{ctx.attempt_number}"
    port = int(options.get("port", DEFAULT_PORT))
    host = backends.host_for(gpu)
    with host.exclusive(ctx):  # judges need the GPU: unload the model, keep it free
        client = BridgeClient(port, out / f"bridge-{_stamp()}.log", settings)
        try:
            rows: list[dict[str, Any]] = client.call(
                "score", ctx, records=records, out=str(out), judge=judge
            )
        finally:
            client.close()
    benchmarks = {(r["model"], r["item_id"]): r["benchmark"] for r in results}
    return [
        {
            "model": row["model"],
            "item_id": row["item_id"],
            "benchmark": benchmarks[(row["model"], row["item_id"])],
            "status": row["status"],
            "correct": bool(row["correct"]),
            "detail": row,
        }
        for row in rows
    ]


def list_items(settings: Settings | None = None) -> list[dict[str, str]]:
    """(item_id, benchmark) of the research's frozen question subset (no question text)."""
    _, _, work = research_config(settings)
    client = BridgeClient(DEFAULT_PORT, work / "tools" / f"bridge-{_stamp()}.log", settings)
    try:
        items: list[dict[str, str]] = client.call("items", timeout_s=600)
        return items
    finally:
        client.close()
