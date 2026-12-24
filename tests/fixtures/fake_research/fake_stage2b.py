"""Fake run_stage2b.ServerManager: a sleeping child process stands in for llama-server."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
import types
from pathlib import Path

import panel_common as P


class FakeServer:
    def __init__(self, model: str) -> None:
        self.n_ctx = P.spec(model)["n_ctx"]
        time.sleep(float(os.environ.get("FAKE_LOAD_SECONDS", "0")))
        self.proc = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(3600)"])
        Path(P.ROOT / "server.pid").write_text(str(self.proc.pid))
        Path(P.ROOT / "gpu_in_use").write_text(model)  # removed again by stop()
        self.info = types.SimpleNamespace(
            load_seconds=0.01,
            layers_offloaded="4/4",
            gpu_model_mib=100.0,
            cpu_model_mib=0.0,
            kv_mib=8.0,
        )

    def args(self) -> list[str]:
        return ["llama-server", "--port", str(P.PORT), "-c", str(self.n_ctx)]

    def pid(self) -> int:
        return self.proc.pid

    def stop(self) -> None:
        if self.proc.poll() is None:
            self.proc.terminate()
            self.proc.wait(timeout=10)
        Path(P.ROOT / "gpu_in_use").unlink(missing_ok=True)


class ServerManager:
    def __init__(self, out: Path) -> None:
        self.out, self.srv, self.model = out, None, None

    def ensure(self, model: str) -> FakeServer:
        if P.spec(model).get("fail_load"):
            raise RuntimeError("fake load failure")
        self.out.mkdir(parents=True, exist_ok=True)
        self.srv, self.model = FakeServer(model), model
        with (self.out / "loads.jsonl").open("a") as f:
            f.write(json.dumps({"model": model, "t": time.time()}) + "\n")
        return self.srv

    def stop(self) -> None:
        if self.srv:
            self.srv.stop()
        self.srv, self.model = None, None
