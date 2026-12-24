"""Fake judge_panel: 'judges' answers of benchmark fake_judged by exact match (fixture)."""

from __future__ import annotations

import json
import os
import time
from pathlib import Path

import panel_common as P


def answers(out: Path) -> dict:
    raise AssertionError("the bridge must replace judge_panel.answers")


def import_stage2b(out: Path) -> None:
    raise AssertionError("the bridge must replace judge_panel.import_stage2b")


def run(out: Path) -> int:
    items = {i["item_id"]: i for i in P.subset_items()}
    time.sleep(float(os.environ.get("FAKE_JUDGE_SECONDS", "0")))
    n = 0
    with (out / "judge.jsonl").open("a") as f:
        for model, rs in answers(out).items():
            for r in rs:
                it = items[r["item_id"]]
                if it["benchmark"] != "fake_judged":
                    continue
                label = "A" if r["final_text"] == it["reference"] else "B"
                f.write(
                    json.dumps(
                        {
                            "model": model,
                            "item_id": r["item_id"],
                            "label": label,
                            "gpu_free": not os.path.exists(P.ROOT / "gpu_in_use"),
                        }
                    )
                    + "\n"
                )
                n += 1
    return n


def labels(out: Path) -> dict:
    path = out / "judge.jsonl"
    if not path.exists():
        return {}
    rows = [json.loads(line) for line in path.read_text().splitlines() if line.strip()]
    return {(r["model"], r["item_id"]): r for r in rows}
