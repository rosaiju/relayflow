"""Fake score_panel.score_panel_model (test fixture)."""

from __future__ import annotations


def score_panel_model(model, rs, items, lab):
    rows = []
    for r in rs:
        it = items[r["item_id"]]
        row = {"model": model, "item_id": r["item_id"], "benchmark": it["benchmark"]}
        if r["status"] != "OK":
            rows.append(row | {"status": "INFRASTRUCTURE_FAILURE", "correct": False})
        elif it["benchmark"] == "fake_judged":
            j = lab.get((model, r["item_id"]))
            rows.append(
                row
                | {
                    "status": "SCORABLE" if j else "UNJUDGED",
                    "correct": bool(j and j["label"] == "A"),
                    "judge_saw_free_gpu": bool(j and j["gpu_free"]),
                }
            )
        else:
            rows.append(row | {"status": "SCORABLE", "correct": r["final_text"] == it["reference"]})
    return rows
