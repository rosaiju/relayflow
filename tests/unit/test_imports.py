"""Every module must import cleanly as the FIRST import of a fresh process.

Regression: `import relayflow.definitions` used to fail with a circular ImportError
(definitions -> engine.errors -> engine/__init__ -> ops -> definitions). It went unnoticed
because the existing entry points import other modules first; the fake model server
(`python -m relayflow.bench.fake_model`) was the first entry point to hit it.
"""

from __future__ import annotations

import pkgutil
import subprocess
import sys

import relayflow


def test_every_module_imports_first() -> None:
    modules = sorted(
        m.name
        for m in pkgutil.walk_packages(relayflow.__path__, "relayflow.")
        if ".migrations." not in m.name and not m.name.endswith("__main__")
    )
    assert "relayflow.definitions" in modules and "relayflow.bench.fake_model" in modules
    procs = {
        m: subprocess.Popen(
            [sys.executable, "-c", f"import {m}"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
            text=True,
        )
        for m in modules
    }
    failures = []
    for m, p in procs.items():
        _, err = p.communicate(timeout=60)
        if p.returncode:
            failures.append(f"{m}: {err.strip().splitlines()[-1]}")
    assert failures == []
