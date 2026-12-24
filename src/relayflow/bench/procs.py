"""Finding and stopping processes this deployment started, from /proc (Linux).

A bridge is started with an environment variable that names its deployment (work directory),
its owner (the worker's pid and start time) and itself. Everything it starts inherits the
variable, so its processes can be identified for certain after both the worker and the bridge
are gone: no pid files, no matching by program name, and a reused pid is never mistaken for
the old process. On systems without /proc nothing is found.
"""

from __future__ import annotations

import contextlib
import hashlib
import logging
import os
import signal
import time
import uuid
from dataclasses import dataclass
from pathlib import Path

log = logging.getLogger("relayflow.bench.procs")

MARKER = "RELAYFLOW_BRIDGE_OWNER"
_PROC = Path("/proc")


@dataclass(frozen=True)
class Marker:
    deployment: str
    owner_pid: int
    owner_start: str
    bridge_id: str

    def __str__(self) -> str:
        return f"{self.deployment}:{self.owner_pid}:{self.owner_start}:{self.bridge_id}"

    @classmethod
    def parse(cls, value: str) -> Marker | None:
        parts = value.split(":")
        if len(parts) != 4 or not parts[1].isdigit():
            return None
        return cls(parts[0], int(parts[1]), parts[2], parts[3])

    def owner_alive(self) -> bool:
        return alive(self.owner_pid) and start_time(self.owner_pid) == self.owner_start


def _stat(pid: int) -> list[str]:
    """/proc/PID/stat from the state field on ([] if the process is gone)."""
    try:
        return (_PROC / str(pid) / "stat").read_text().rpartition(")")[2].split()
    except OSError:
        return []


def start_time(pid: int) -> str:
    fields = _stat(pid)
    return fields[19] if len(fields) > 19 else ""


def alive(pid: int) -> bool:
    """Still running. A zombie counts as gone. Says nothing about the process's GPU memory:
    when the driver frees it is neither checked nor measured."""
    fields = _stat(pid)
    return bool(fields) and fields[0] not in ("Z", "X")


def parent(pid: int) -> int:
    fields = _stat(pid)
    return int(fields[1]) if fields else 0


def deployment_id(work_dir: Path) -> str:
    return hashlib.sha256(str(work_dir.resolve()).encode()).hexdigest()[:16]


def new_marker(work_dir: Path) -> Marker:
    me = os.getpid()
    return Marker(deployment_id(work_dir), me, start_time(me), uuid.uuid4().hex)


def marked(work_dir: Path) -> dict[int, Marker]:
    """Live processes of this user that a bridge of this deployment started, or is."""
    found: dict[int, Marker] = {}
    prefix = f"{MARKER}=".encode()
    wanted = deployment_id(work_dir)
    if not _PROC.is_dir():
        return found
    for entry in _PROC.iterdir():
        if not entry.name.isdigit():
            continue
        try:
            environ = (entry / "environ").read_bytes()
        except OSError:  # another user's process, or gone
            continue
        for var in environ.split(b"\0"):
            if var.startswith(prefix):
                marker = Marker.parse(var[len(prefix) :].decode(errors="replace"))
                if marker and marker.deployment == wanted and alive(int(entry.name)):
                    found[int(entry.name)] = marker
    return found


def kill_and_wait(pids: list[int], timeout: float = 30.0) -> list[int]:
    """SIGKILL, then wait until they are gone or the timeout passes. Returns (and logs) those
    still alive then: empty means all are gone, not that their GPU memory is free already."""
    for pid in pids:
        with contextlib.suppress(OSError):
            os.kill(pid, getattr(signal, "SIGKILL", signal.SIGTERM))
    deadline = time.monotonic() + timeout
    while any(alive(p) for p in pids) and time.monotonic() < deadline:
        time.sleep(0.05)
    survivors = [p for p in pids if alive(p)]
    if survivors:
        log.warning("still alive %.1f s after SIGKILL: %s", timeout, survivors)
    return survivors


def kill_bridge(work_dir: Path, bridge_id: str) -> list[int]:
    """Stop whatever is left of one bridge. Returns only the processes that are gone."""
    pids = sorted(p for p, m in marked(work_dir).items() if m.bridge_id == bridge_id)
    survivors = kill_and_wait(pids)
    return [p for p in pids if p not in survivors]


def reap_orphans(work_dir: Path) -> list[int]:
    """Stop processes whose worker no longer exists (it was killed and could not). Returns
    only those that are gone; a survivor is found again by the next call."""
    pids = sorted(p for p, m in marked(work_dir).items() if not m.owner_alive())
    survivors = kill_and_wait(pids)
    return [p for p in pids if p not in survivors]
