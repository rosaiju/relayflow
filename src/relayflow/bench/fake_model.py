"""A fake model server for local benchmark tests: no GPU, no model weights.

It behaves like a model server where that matters for durability:
* it is a separate process, started by the worker, that outlives a killed worker
  (like an orphaned llama-server);
* loading takes `load_seconds`;
* each resource (GPU) has a simulated memory budget (`gpu_mib`); a server that would push
  the live servers on that resource past it fails to load with "CUDA out of memory", so an
  orphan that was not cleaned up makes the next load fail the way a real one would;
* answers are deterministic: the same (model, item, seed) always gives the same text.

Fake items ask "What is A + B?"; a model answers correctly when a hash of
(model, item, seed) falls under its `skill` (0..100).

Run as a process:  python -m relayflow.bench.fake_model --model M --resource R --state-dir D
                   --mib N --gpu-mib N --load-seconds S --token T
"""

from __future__ import annotations

import argparse
import contextlib
import hashlib
import json
import os
import re
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.request
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

from relayflow.bench.backends import BackendBroken, LoadInfo, ModelOutOfMemory, backend
from relayflow.bench.data import Item
from relayflow.tasks.registry import TaskContext

DEFAULTS: dict[str, Any] = {
    "load_seconds": 1.0,
    "seconds_per_item": 0.2,
    "gpu_mib": 24000,
    "model_mib": 12000,
    "skill": 70,
}


def state_dir(resource: str) -> Path:
    base = os.environ.get("RELAYFLOW_BENCH_FAKE_DIR") or os.path.join(
        tempfile.gettempdir(), "relayflow-fake-gpu"
    )
    path = Path(base) / resource
    path.mkdir(parents=True, exist_ok=True)
    return path


def _h(*parts: object) -> int:
    return int(hashlib.sha256("|".join(map(str, parts)).encode()).hexdigest()[:12], 16)


def fake_answer(model: str, skill: int, item_id: str, prompt: str, seed: int) -> dict[str, Any]:
    nums = [int(n) for n in re.findall(r"-?\d+", prompt)[:2]]
    truth = sum(nums) if len(nums) == 2 else 0
    roll = _h(model, item_id, seed) % 100
    answer = truth if roll < skill else truth + 1 + roll % 7
    words = 20 + _h("len", model, item_id, seed) % 60
    reasoning = " ".join(f"step{_h('w', model, item_id, seed, i) % 997}" for i in range(words))
    return {
        "reasoning_text": reasoning,
        "final_text": f"ANSWER: {answer}",
        "completion_tokens": words + 3,
        "finish_reason": "stop",
    }


# --------------------------------------------------------------------------- server process


def _live_servers(directory: Path, exclude_token: str) -> list[dict[str, Any]]:
    live = []
    for f in directory.glob("server-*.json"):
        try:
            info = json.loads(f.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
        if info.get("token") == exclude_token:
            continue
        if _health(info) is not None:
            live.append(info)
    return live


def serve(args: argparse.Namespace) -> int:
    directory = Path(args.state_dir)
    me = os.getpid()
    time.sleep(args.load_seconds)  # "loading weights"
    used = sum(int(s.get("mib", 0)) for s in _live_servers(directory, args.token))
    if used + args.mib > args.gpu_mib:
        print(
            f"CUDA error: out of memory (fake): need {args.mib} MiB, "
            f"{args.gpu_mib - used} MiB free of {args.gpu_mib}",
            file=sys.stderr,
            flush=True,
        )
        return 3

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *_: Any) -> None:  # quiet
            pass

        def _send(self, code: int, body: dict[str, Any]) -> None:
            raw = json.dumps(body).encode()
            self.send_response(code)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(raw)))
            self.end_headers()
            self.wfile.write(raw)

        def do_GET(self) -> None:
            if self.path == "/health":
                self._send(200, {"pid": me, "token": args.token, "model": args.model})
            else:
                self._send(404, {})

        def do_POST(self) -> None:
            length = int(self.headers.get("Content-Length") or 0)
            body = json.loads(self.rfile.read(length) or b"{}")
            if self.path == "/shutdown" and body.get("token") == args.token:
                self._send(200, {"stopping": True})
                threading.Thread(target=server.shutdown, daemon=True).start()
                return
            if self.path == "/generate":
                time.sleep(float(body.get("seconds", 0)))
                out = fake_answer(
                    args.model, args.skill, body["item_id"], body["prompt"], int(body["seed"])
                )
                self._send(200, out | {"model": args.model, "server_pid": me})
                return
            self._send(404, {})

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    # Named by the token, not the pid: on Windows a venv python.exe is a launcher whose pid
    # differs from the interpreter that actually runs this server.
    state = directory / f"server-{args.token}.json"
    info = {
        "pid": me,
        "port": server.server_address[1],
        "token": args.token,
        "model": args.model,
        "mib": args.mib,
    }
    tmp = state.with_suffix(".tmp")
    tmp.write_text(json.dumps(info), encoding="utf-8")
    os.replace(tmp, state)  # atomic: the worker sees a complete file or none
    try:
        server.serve_forever(poll_interval=0.2)
    finally:
        state.unlink(missing_ok=True)
    return 0


# --------------------------------------------------------------------------- client side


def _health(info: dict[str, Any], timeout: float = 1.0) -> dict[str, Any] | None:
    try:
        with urllib.request.urlopen(
            f"http://127.0.0.1:{info['port']}/health", timeout=timeout
        ) as resp:
            body: dict[str, Any] = json.loads(resp.read())
    except (OSError, ValueError, KeyError):
        return None
    if body.get("pid") != info.get("pid") or body.get("token") != info.get("token"):
        return None  # something else answered on that port
    return body


def _post(port: int, path: str, body: dict[str, Any], timeout: float) -> dict[str, Any]:
    req = urllib.request.Request(
        f"http://127.0.0.1:{port}{path}",
        data=json.dumps(body).encode(),
        headers={"Content-Type": "application/json"},
        method="POST",
    )
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        out: dict[str, Any] = json.loads(resp.read())
        return out


def reap_orphans(resource: str) -> list[int]:
    """Stop fake servers left on this resource by a killed worker. Only servers that prove
    their identity (pid + token over HTTP) are stopped, so a reused pid is never killed."""
    stopped = []
    directory = state_dir(resource)
    for f in directory.glob("server-*.json"):
        try:
            info = json.loads(f.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
        if _health(info) is None:
            f.unlink(missing_ok=True)  # dead server: stale file
            continue
        with contextlib.suppress(OSError):
            _post(info["port"], "/shutdown", {"token": info["token"]}, timeout=5)
        deadline = time.monotonic() + 10
        while _health(info) is not None and time.monotonic() < deadline:
            time.sleep(0.1)
        f.unlink(missing_ok=True)
        stopped.append(int(info["pid"]))
    return stopped


class FakeBackend:
    def __init__(self, options: dict[str, Any], resource: str) -> None:
        self.options = DEFAULTS | options
        self.resource = resource
        self.model = ""
        self.skill = int(self.options["skill"])
        self.info: dict[str, Any] | None = None
        self.proc: Any = None
        self.log: Path | None = None

    def load(self, ctx: TaskContext, model: str, model_options: dict[str, Any]) -> LoadInfo:
        import subprocess

        opts = self.options | model_options
        self.model, self.skill = model, int(opts["skill"])
        t0 = time.monotonic()
        reaped = reap_orphans(self.resource)
        directory = state_dir(self.resource)
        token = uuid.uuid4().hex
        log = directory / f"load-{token[:8]}.log"
        with log.open("w", encoding="utf-8") as log_file:
            self.proc = subprocess.Popen(
                [
                    sys.executable,
                    "-m",
                    "relayflow.bench.fake_model",
                    "--model",
                    model,
                    "--resource",
                    self.resource,
                    "--state-dir",
                    str(directory),
                    "--mib",
                    str(int(opts["model_mib"])),
                    "--gpu-mib",
                    str(int(opts["gpu_mib"])),
                    "--load-seconds",
                    str(float(opts["load_seconds"])),
                    "--skill",
                    str(self.skill),
                    "--token",
                    token,
                ],
                stdout=log_file,
                stderr=subprocess.STDOUT,
            )
        state = directory / f"server-{token}.json"
        while not state.exists():
            if self.proc.poll() is not None:
                message = log.read_text(encoding="utf-8").strip()
                with contextlib.suppress(OSError):
                    log.unlink(missing_ok=True)
                if "out of memory" in message:
                    raise ModelOutOfMemory(message)
                raise BackendBroken(f"fake server exited {self.proc.returncode}: {message}")
            try:
                ctx.check()
            except BaseException:
                self.unload()
                raise
            time.sleep(0.05)
        self.log = log  # the running server holds it open (Windows): removed on unload
        self.info = json.loads(state.read_text(encoding="utf-8"))
        return LoadInfo(
            model=model,
            seconds=round(time.monotonic() - t0, 3),
            detail={"server_pid": self.info["pid"], "orphans_reaped": reaped},
        )

    def generate(self, ctx: TaskContext, item: Item, *, seed: int) -> dict[str, Any]:
        assert self.info is not None
        seconds = float(self.options["seconds_per_item"]) * (
            0.5 + (_h("t", self.model, item.item_id) % 100) / 100
        )
        result: dict[str, Any] = {}

        def call() -> None:
            try:
                result["out"] = _post(
                    self.info["port"],  # type: ignore[index]
                    "/generate",
                    {
                        "item_id": item.item_id,
                        "prompt": item.prompt,
                        "seed": seed,
                        "seconds": seconds,
                    },
                    timeout=seconds + 30,
                )
            except BaseException as exc:
                result["error"] = exc

        t = threading.Thread(target=call, daemon=True)
        t.start()
        while t.is_alive():
            ctx.sleep(0.02)  # cooperative: raises on cancel / timeout / lost lease
        if "error" in result:
            exc = result["error"]
            if isinstance(exc, (urllib.error.URLError, ConnectionError, OSError)):
                raise BackendBroken(f"fake server unreachable: {exc}")
            raise exc
        out: dict[str, Any] = result["out"]
        return out

    def alive(self) -> bool:
        return (
            self.proc is not None
            and self.proc.poll() is None
            and self.info is not None
            and _health(self.info) is not None
        )

    def unload(self) -> None:
        if self.info is not None:
            with contextlib.suppress(OSError):
                _post(self.info["port"], "/shutdown", {"token": self.info["token"]}, timeout=5)
        if self.proc is not None:
            try:
                self.proc.wait(timeout=10)
            except Exception:
                self.proc.kill()
        if self.log is not None:
            with contextlib.suppress(OSError):
                self.log.unlink(missing_ok=True)
        self.proc, self.info, self.log = None, None, None


@backend("fake")
def _fake(options: dict[str, Any], resource: str) -> FakeBackend:
    return FakeBackend(options, resource)


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=__doc__)
    p.add_argument("--model", required=True)
    p.add_argument("--resource", required=True)
    p.add_argument("--state-dir", required=True)
    p.add_argument("--mib", type=int, default=DEFAULTS["model_mib"])
    p.add_argument("--gpu-mib", type=int, default=DEFAULTS["gpu_mib"])
    p.add_argument("--load-seconds", type=float, default=DEFAULTS["load_seconds"])
    p.add_argument("--skill", type=int, default=DEFAULTS["skill"])
    p.add_argument("--token", required=True)
    return serve(p.parse_args(argv))


if __name__ == "__main__":
    sys.exit(main())
