"""Fake run_panel.run_item: one scripted answer per item (test fixture)."""

from __future__ import annotations

import os
import time

import fake_stage2b as R
import panel_common as P


def run_item(sm, out, model, item):
    fake = item.get("fake", {})
    if fake.get("crash"):
        os._exit(3)
    time.sleep(float(fake.get("sleep", 0)))
    print("fake research log line on stdout")  # must not break the bridge protocol
    status = "INFRASTRUCTURE_FAILURE" if fake.get("infra") else "OK"
    return {
        "item_id": item["item_id"],
        "model": model,
        "benchmark": item["benchmark"],
        "status": status,
        "attempt": 3 if fake.get("infra") else 1,
        "seconds": 0.01,
        "seed": 7,
        "reasoning_text": "thinking",
        "final_text": fake.get("answer", ""),
        "error": "fake infra" if fake.get("infra") else None,
        "server_alive": sm.srv is not None and sm.srv.proc.poll() is None,
    }


__all__ = ["P", "R", "run_item"]
