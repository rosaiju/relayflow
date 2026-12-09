"""Benchmark data files on the worker's host, verified by SHA-256.

Data never travels through the API or the run input: a run names a file (relative to
RELAYFLOW_BENCH_DATA_DIR) and its SHA-256, and every process that needs the file reads its
own copy and refuses it if the hash differs.

Items file:  {"format": "relayflow-bench-items/1",
              "items": [{"item_id": str, "benchmark": str, "prompt": str}, ...]}
"prompt" may be omitted (empty) for a backend that reads each question from its own
frozen, hash-checked item file, such as "research" (spec 12, 1.4).
"""

from __future__ import annotations

import hashlib
import json
import threading
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from relayflow.tasks.registry import PermanentTaskError

ITEMS_FORMAT = "relayflow-bench-items/1"


@dataclass(frozen=True)
class Item:
    item_id: str
    benchmark: str
    prompt: str


_cache: dict[tuple[str, str], Any] = {}
_lock = threading.Lock()


def data_dir() -> Path:
    from relayflow.config import get_settings

    configured = get_settings().bench_data_dir
    if not configured:
        raise PermanentTaskError("RELAYFLOW_BENCH_DATA_DIR is not set on this worker")
    return Path(configured)


def resolve(name: str, base: Path | None = None) -> Path:
    """A plain file name inside the data directory (no paths, no traversal)."""
    if not name or Path(name).name != name or name.startswith("."):
        raise PermanentTaskError(f"data file must be a plain file name, got {name!r}")
    return (base or data_dir()) / name


def read_verified(name: str, sha256: str, base: Path | None = None) -> bytes:
    path = resolve(name, base)
    try:
        raw = path.read_bytes()
    except FileNotFoundError:
        raise PermanentTaskError(f"data file {name!r} not found in {path.parent}") from None
    actual = hashlib.sha256(raw).hexdigest()
    if actual != sha256:
        raise PermanentTaskError(
            f"data file {name!r} has SHA-256 {actual[:16]}…, the run expects {sha256[:16]}…"
        )
    return raw


def parse_items(raw: bytes) -> dict[str, Item]:
    doc = json.loads(raw)
    if not isinstance(doc, dict) or doc.get("format") != ITEMS_FORMAT:
        raise PermanentTaskError(f"items file must have format {ITEMS_FORMAT!r}")
    items: dict[str, Item] = {}
    for entry in doc.get("items", []):
        item = Item(str(entry["item_id"]), str(entry["benchmark"]), str(entry.get("prompt", "")))
        if item.item_id in items:
            raise PermanentTaskError(f"duplicate item_id {item.item_id!r} in items file")
        items[item.item_id] = item
    if not items:
        raise PermanentTaskError("items file has no items")
    return items


def load_items(ref: dict[str, Any], base: Path | None = None) -> dict[str, Item]:
    """Items by id, cached per (file, hash) for the life of the process."""
    key = (str(ref["file"]), str(ref["sha256"]))
    with _lock:
        if key not in _cache:
            _cache[key] = parse_items(read_verified(key[0], key[1], base))
        items: dict[str, Item] = _cache[key]
        return items


def load_json(name: str, sha256: str, base: Path | None = None) -> Any:
    key = (name, sha256)
    with _lock:
        if key not in _cache:
            _cache[key] = json.loads(read_verified(name, sha256, base))
        return _cache[key]
