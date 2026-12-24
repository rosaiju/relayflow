"""What happens to the bridge and llama-server when their worker is hard-killed (spec 12).

Nothing may keep the GPU or block the restarted worker. Real processes: a stand-in worker
(its own Python process) loads the fake research model and is then SIGKILLed.
"""

from __future__ import annotations

import os
import signal
import subprocess
import sys
import time
from collections.abc import Iterator
from functools import partial
from pathlib import Path
from typing import Any

import pytest
from test_research_backend import ITEMS, ctx, item

from conftest import FakeResearch
from relayflow.bench import procs, research
from relayflow.bench.backends import BackendBroken
from relayflow.testing import wait_for

pytestmark = [
    pytest.mark.slow,
    pytest.mark.skipif(sys.platform != "linux", reason="needs /proc and process groups"),
]

WORKER = """
import sys, time, uuid
from relayflow.bench import research
from relayflow.bench.data import Item
from relayflow.tasks.registry import TaskContext
ctx = TaskContext(run_id=uuid.uuid4(), task_key="g", attempt_number=1,
                  deadline=time.monotonic() + 600, resource="gpu0")
b = research.ResearchBackend({"port": 18191}, "gpu0")
b.load(ctx, "fake-model", {})
print(b.client.proc.pid, flush=True)
if sys.argv[1] == "generating":
    b.generate(ctx, Item("slow", "fake_exact", ""), seed=1)
time.sleep(600)
"""


@pytest.fixture
def env(fake_research: FakeResearch) -> FakeResearch:
    fake_research.write(ITEMS)
    return fake_research


class Victim:
    def __init__(self, env: FakeResearch, mode: str) -> None:
        self.proc = subprocess.Popen(
            [sys.executable, "-c", WORKER, mode], stdout=subprocess.PIPE, text=True
        )
        assert self.proc.stdout is not None
        self.bridge = int(self.proc.stdout.readline())
        self.server = int((env.root / "server.pid").read_text())
        time.sleep(0.5)  # let the "generating" worker get into its question
        assert procs.alive(self.bridge) and procs.alive(self.server)

    def kill(self) -> None:
        self.proc.kill()
        self.proc.wait()


@pytest.fixture
def victims() -> Iterator[list[Victim]]:
    made: list[Victim] = []
    yield made
    for v in made:
        for pid in (v.proc.pid, v.bridge, v.server):
            if procs.alive(pid):
                os.kill(pid, signal.SIGKILL)


def load_here() -> tuple[research.ResearchBackend, Any]:
    b = research.ResearchBackend({"port": 18191}, "gpu0")
    return b, b.load(ctx(), "fake-model", {})


@pytest.mark.parametrize("mode", ["idle", "generating"])
def test_killed_worker_takes_bridge_and_server_with_it(
    env: FakeResearch, victims: list[Victim], mode: str
) -> None:
    v = Victim(env, mode)
    victims.append(v)
    v.kill()
    wait_for(lambda: not procs.alive(v.bridge) and not procs.alive(v.server), timeout=5)
    b, info = load_here()  # the restarted worker gets the GPU at the first try
    assert info.detail["orphans_reaped"] == []
    b.unload()


def test_orphaned_server_is_reaped_by_the_next_load(
    env: FakeResearch, victims: list[Victim]
) -> None:
    v = Victim(env, "generating")
    victims.append(v)
    os.kill(v.proc.pid, signal.SIGSTOP)  # neither may clean up after the other
    os.kill(v.bridge, signal.SIGSTOP)
    os.kill(v.bridge, signal.SIGKILL)
    v.kill()
    time.sleep(0.5)
    assert procs.alive(v.server), "the scenario needs an orphan"
    b, info = load_here()
    assert info.detail["orphans_reaped"] == [v.server]
    assert not procs.alive(v.server)
    b.unload()


def test_a_live_workers_processes_are_never_reaped(
    env: FakeResearch, victims: list[Victim], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    v = Victim(env, "idle")
    victims.append(v)
    assert procs.reap_orphans(env.work) == []
    assert procs.alive(v.bridge) and procs.alive(v.server)
    os.kill(v.proc.pid, signal.SIGSTOP)
    os.kill(v.bridge, signal.SIGSTOP)
    os.kill(v.bridge, signal.SIGKILL)
    v.kill()
    assert procs.reap_orphans(tmp_path / "another-work-dir") == []  # not this deployment's
    assert procs.alive(v.server)
    assert procs.reap_orphans(env.work) == [v.server]


def test_a_process_that_survives_the_kill_is_not_reported_as_stopped(
    env: FakeResearch,
    victims: list[Victim],
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    """A process stuck in the kernel can outlive SIGKILL and the timeout. Simulated: signals
    to the model server are dropped, while the bridge dies normally."""
    v = Victim(env, "idle")
    victims.append(v)
    os.kill(v.bridge, signal.SIGSTOP)  # it must not clean up by itself
    v.kill()
    bridge_id = procs.marked(env.work)[v.server].bridge_id
    real_kill = os.kill
    with monkeypatch.context() as m:
        m.setattr(os, "kill", lambda pid, sig: None if pid == v.server else real_kill(pid, sig))
        m.setattr(procs, "kill_and_wait", partial(procs.kill_and_wait, timeout=0.5))
        assert procs.reap_orphans(env.work) == [v.bridge]
        assert procs.alive(v.server)
        assert f"still alive 0.5 s after SIGKILL: [{v.server}]" in caplog.text
        assert procs.kill_bridge(env.work, bridge_id) == []
    assert procs.reap_orphans(env.work) == [v.server]  # found again, and gone this time


def test_bridge_killed_alone_leaves_no_server(env: FakeResearch) -> None:
    b, _ = load_here()
    server = int((env.root / "server.pid").read_text())
    assert b.client is not None
    os.kill(b.client.proc.pid, signal.SIGKILL)
    with pytest.raises(BackendBroken):
        b.generate(ctx(), item("q1"), seed=1)
    wait_for(lambda: not procs.alive(server), timeout=5)
    b.unload()
