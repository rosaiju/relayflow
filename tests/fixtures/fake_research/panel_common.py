"""Fake panel_common: frozen subset, model registry, GPU check (test fixture)."""

from __future__ import annotations

import json
import os
import types
from pathlib import Path

ROOT = Path(os.environ["FAKE_RESEARCH_ROOT"])
SUBSET_FILE = ROOT / "subset.json"
REGISTRY_FILE = ROOT / "registry.json"
os.environ["CUDA_VISIBLE_DEVICES"] = "1"
C = types.SimpleNamespace(ITEMS_FILE=ROOT / "items.jsonl")
PORT = int(os.environ["PANEL_PORT"])


def subset_items() -> list[dict]:
    ids = json.loads(SUBSET_FILE.read_text())["item_ids"]
    by_id = {}
    for line in C.ITEMS_FILE.read_text().splitlines():
        if line.strip():
            item = json.loads(line)
            by_id[item["item_id"]] = item
    return [by_id[i] for i in ids]


def spec(model: str) -> dict:
    return json.loads(REGISTRY_FILE.read_text())["models"][model]


def gpu1_busy_by_others() -> list[str]:
    """A fake llama-server that is still running holds the "GPU", like a real orphan."""
    pid_file = ROOT / "server.pid"
    if pid_file.exists():
        stat = Path(f"/proc/{pid_file.read_text()}/stat")
        if stat.exists() and stat.read_text().rpartition(")")[2].split()[0] != "Z":
            return [f"{pid_file.read_text()}, fake llama-server"]
    return json.loads(os.environ.get("FAKE_GPU_OTHERS", "[]"))
