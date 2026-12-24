"""Bridge to the research harness, run under the RESEARCH interpreter (spec 12, 1.4).

    <research python> -I research_bridge.py --code-dir DIR --port PORT

This file belongs to RelayFlow but deliberately imports nothing from it (and only the
standard library): it is started by `relayflow.bench.research` with the research project's
own Python, so the research code runs with exactly its own libraries, unchanged, from
where it lives (DIR). It contains no research code, prompts, questions or answers.

Protocol: one JSON request per line on stdin, one JSON reply per line on the original
stdout (fd 1 is then pointed at stderr, so the research code's prints go to the log).
Reply: {"ok": true, "result": ...} or {"ok": false, "kind": "...", "error": "..."}.

If stdin closes without an "exit" request the worker is gone (it was killed): the bridge
kills everything it started and itself at once, even in the middle of a question, so that
no llama-server keeps the GPU.

Operations (all through the research modules' own functions):
  hello                  file hashes and the llama-server build, for the record
  items                  [{item_id, benchmark}] of the frozen question subset
  load  {model, out, verify_gguf}
                         refuse if another process uses the GPU or nvidia-smi fails, then
                         start the model's llama-server with the frozen settings
                         (run_stage2b.ServerManager.ensure -> panel_common.PanelServer)
  generate {model, item_id, benchmark}
                         one question exactly as the panel runner does it
                         (run_panel.run_item: per-item seed rule, loop detector, budgets,
                         up to 3 attempts with a server restart on infrastructure errors)
  unload                 stop the server (ServerManager.stop)
  alive                  is the llama-server process still running
  score {records, out, judge}
                         judges (judge_panel.run, both judges) for the given answers, then
                         score_panel.score_panel_model with the panel's primary-judge rule
"""

from __future__ import annotations

import argparse
import contextlib
import hashlib
import importlib
import json
import os
import queue
import signal
import subprocess
import sys
import threading
import traceback
from pathlib import Path
from typing import Any


class BridgeError(Exception):
    def __init__(self, kind: str, message: str) -> None:
        super().__init__(message)
        self.kind = kind


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as f:
        for chunk in iter(lambda: f.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


class Bridge:
    def __init__(self, code_dir: Path, port: int) -> None:
        # panel_common reads PANEL_PORT when it is imported and pins CUDA to the RTX GPU.
        os.environ["PANEL_PORT"] = str(port)
        sys.path.insert(0, str(code_dir))
        self.P: Any = importlib.import_module("panel_common")
        self.RP: Any = importlib.import_module("run_panel")
        self.R: Any = self.RP.R  # run_stage2b, as the panel runner uses it
        self.C: Any = self.P.C  # s2b_common
        self.code_dir = code_dir
        self.port = port
        self.sm: Any = None
        self.model: str | None = None
        self._items: dict[str, dict[str, Any]] | None = None

    # ---------------------------------------------------------------- helpers

    def items(self) -> dict[str, dict[str, Any]]:
        if self._items is None:
            self._items = {i["item_id"]: i for i in self.P.subset_items()}
        return self._items

    def gpu_check(self) -> None:
        """Never start next to another GPU job, and never without working telemetry."""
        gpu = os.environ.get("CUDA_VISIBLE_DEVICES", "")
        probe = subprocess.run(
            ["nvidia-smi", "-i", gpu, "--query-gpu=name,driver_version", "--format=csv,noheader"],
            capture_output=True,
            text=True,
            timeout=30,
        )
        if probe.returncode != 0:
            raise BridgeError("nvidia_smi", f"nvidia-smi failed: {probe.stdout.strip()[:300]}")
        others = self.P.gpu1_busy_by_others()
        if others:
            raise BridgeError("gpu_busy", f"GPU {gpu} is used by other processes: {others}")

    # ---------------------------------------------------------------- operations

    def op_hello(self, req: dict[str, Any]) -> dict[str, Any]:
        out: dict[str, Any] = {
            "python": sys.version.split()[0],
            "code_dir": str(self.code_dir),
            "port": self.port,
            "cuda_visible_devices": os.environ.get("CUDA_VISIBLE_DEVICES"),
            "subset_sha256": sha256_file(Path(self.P.SUBSET_FILE)),
            "items_sha256": sha256_file(Path(self.C.ITEMS_FILE)),
            "registry_sha256": sha256_file(Path(self.P.REGISTRY_FILE)),
        }
        model = req.get("model")
        if model:
            spec = self.P.spec(model)
            binary = Path(spec["llama_bin_dir"]) / "llama-server"
            version = subprocess.run(
                [str(binary), "--version"], capture_output=True, text=True, timeout=60
            )
            out |= {
                "model": model,
                "llama_build": spec["llama_build"],
                "llama_version": (version.stdout + version.stderr).strip()[-300:],
                "template_sha256": sha256_file(Path(spec["template_path"])),
                "gguf_path": spec["gguf_path"],
                "gguf_size_ok": Path(spec["gguf_path"]).stat().st_size == spec["gguf_size"],
            }
        return out

    def op_items(self, req: dict[str, Any]) -> list[dict[str, str]]:
        return [{"item_id": i, "benchmark": it["benchmark"]} for i, it in self.items().items()]

    def op_load(self, req: dict[str, Any]) -> dict[str, Any]:
        model = req["model"]
        spec = self.P.spec(model)
        if spec.get("status") != "ready":
            raise BridgeError("model", f"{model} is not 'ready' in the model registry")
        gguf = Path(spec["gguf_path"])
        if gguf.stat().st_size != spec["gguf_size"]:
            raise BridgeError("gguf", f"{gguf.name}: size differs from the registry")
        gguf_sha = None
        if req.get("verify_gguf"):
            gguf_sha = sha256_file(gguf)
            if gguf_sha != spec["gguf_sha256"]:
                raise BridgeError("gguf", f"{gguf.name}: SHA-256 differs from the registry")
        self.op_unload({})
        self.gpu_check()
        self.sm = self.R.ServerManager(Path(req["out"]))
        srv = self.sm.ensure(model)
        self.model = model
        info = srv.info
        return {
            "load_seconds": info.load_seconds,
            "layers": info.layers_offloaded,
            "gpu_model_mib": info.gpu_model_mib,
            "cpu_model_mib": info.cpu_model_mib,
            "kv_mib": info.kv_mib,
            "n_ctx": srv.n_ctx,
            "args": srv.args()[1:],
            "gguf_sha256_verified": gguf_sha,
            "server_pid": srv.pid(),
        }

    def op_generate(self, req: dict[str, Any]) -> dict[str, Any]:
        if self.sm is None or self.model != req["model"]:
            raise BridgeError("not_loaded", f"{req['model']} is not loaded")
        item = self.items().get(req["item_id"])
        if item is None:
            raise BridgeError("item", f"{req['item_id']} is not in the frozen subset")
        if item["benchmark"] != req["benchmark"]:
            raise BridgeError(
                "item", f"{req['item_id']} is {item['benchmark']}, not {req['benchmark']}"
            )
        rec: dict[str, Any] = self.RP.run_item(self.sm, Path(self.sm.out), self.model, item)
        return rec

    def op_unload(self, req: dict[str, Any]) -> dict[str, Any]:
        if self.sm is not None:
            self.sm.stop()
        self.sm, self.model = None, None
        return {}

    def op_alive(self, req: dict[str, Any]) -> bool:
        srv = self.sm.srv if self.sm is not None else None
        return bool(srv and srv.proc and srv.proc.poll() is None)

    def op_score(self, req: dict[str, Any]) -> list[dict[str, Any]]:
        JP: Any = importlib.import_module("judge_panel")
        SP: Any = importlib.import_module("score_panel")
        records: dict[str, list[dict[str, Any]]] = req["records"]
        out = Path(req["out"])
        out.mkdir(parents=True, exist_ok=True)
        # Judge only THESE answers (the panel's judge_panel.answers reads its own run
        # directory and the reused Stage 2B models), and do not import Stage 2B verdicts.
        JP.answers = lambda _out: records
        JP.import_stage2b = lambda _out: None
        if req.get("judge", True):
            self.op_unload({})
            self.gpu_check()
            JP.run(out)
        labels = JP.labels(out)
        items = self.items()
        rows: list[dict[str, Any]] = []
        for model, rs in records.items():
            rows += SP.score_panel_model(model, rs, items, labels)
        return rows


def descendants(root: int) -> list[int]:
    """Pids of every process below `root`, from /proc (empty where there is none)."""
    children: dict[int, list[int]] = {}
    for stat in Path("/proc").glob("[0-9]*/stat"):
        try:
            fields = stat.read_text().rpartition(")")[2].split()
        except OSError:
            continue
        children.setdefault(int(fields[1]), []).append(int(stat.parent.name))
    found, todo = [], [root]
    while todo:
        for pid in children.get(todo.pop(), []):
            found.append(pid)
            todo.append(pid)
    return found


def die_with_children() -> None:
    if sys.platform == "win32":
        os._exit(1)
    for pid in descendants(os.getpid()):  # also those outside this process group
        with contextlib.suppress(OSError):
            os.kill(pid, signal.SIGKILL)
    if os.getpgrp() == os.getpid():
        os.killpg(os.getpid(), signal.SIGKILL)
    os._exit(1)


def read_requests(requests: queue.Queue[str]) -> None:
    for line in sys.stdin:
        if line.strip():
            requests.put(line)
    die_with_children()


def main() -> int:
    ap = argparse.ArgumentParser()
    ap.add_argument("--code-dir", required=True, type=Path)
    ap.add_argument("--port", required=True, type=int)
    args = ap.parse_args()
    proto = os.fdopen(os.dup(1), "w", encoding="utf-8", buffering=1)
    os.dup2(2, 1)  # everything else printed (the research code logs with print) -> stderr
    sys.stdout = sys.stderr

    def reply(msg: dict[str, Any]) -> None:
        proto.write(json.dumps(msg, ensure_ascii=False, default=str) + "\n")
        proto.flush()

    requests: queue.Queue[str] = queue.Queue()
    threading.Thread(target=read_requests, args=(requests,), daemon=True).start()
    try:
        bridge = Bridge(args.code_dir, args.port)
    except Exception as e:
        reply(
            {"ok": False, "kind": "import", "error": f"{e!r}", "traceback": traceback.format_exc()}
        )
        return 1
    reply({"ok": True, "result": "ready"})
    while True:
        req = json.loads(requests.get())
        op = req.get("op")
        if op == "exit":
            bridge.op_unload({})
            reply({"ok": True, "result": None})
            return 0
        handler = getattr(bridge, f"op_{op}", None)
        try:
            if handler is None:
                raise BridgeError("protocol", f"unknown op {op!r}")
            reply({"ok": True, "result": handler(req)})
        except BridgeError as e:
            reply({"ok": False, "kind": e.kind, "error": str(e)})
        except Exception as e:
            reply(
                {
                    "ok": False,
                    "kind": "exception",
                    "error": repr(e)[:2000],
                    "traceback": traceback.format_exc()[-4000:],
                }
            )


if __name__ == "__main__":
    sys.exit(main())
