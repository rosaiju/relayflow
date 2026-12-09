"""Scorers for the final `score` step.

A scorer receives every stored generation result of the run and returns one score per
(model, item). It runs on the scoring worker (resource "scoring" by default), which is the
only process that needs the answer key. Results it cannot score yet (e.g. student questions
that need a sandbox) are returned with status PENDING_SCORING and no verdict.

Built-in: "fake" (exact match against a key file, for local tests). Real scorers register
from a plugin module (RELAYFLOW_TASK_MODULES) with @scorer("name").
"""

from __future__ import annotations

import re
import time
from collections.abc import Callable
from typing import Any

from relayflow.bench import data
from relayflow.tasks.registry import PermanentTaskError, TaskContext

PENDING = "PENDING_SCORING"
KEY_FORMAT = "relayflow-bench-key/1"

# (results, options, ctx) -> scores. Each result: {"model", "item_id", "benchmark", "raw"}.
# Each score: {"model", "item_id", "benchmark", "status", "correct", "detail"}.
# ctx is the score step's TaskContext (run id, cooperative checks).
Scorer = Callable[[list[dict[str, Any]], dict[str, Any], TaskContext], list[dict[str, Any]]]
_SCORERS: dict[str, Scorer] = {}


def scorer(name: str) -> Callable[[Scorer], Scorer]:
    def decorator(fn: Scorer) -> Scorer:
        if name in _SCORERS:
            raise ValueError(f"scorer {name!r} registered twice")
        _SCORERS[name] = fn
        return fn

    return decorator


def get_scorer(name: str) -> Scorer:
    try:
        return _SCORERS[name]
    except KeyError:
        raise PermanentTaskError(f"unknown scorer {name!r} on this worker") from None


ANSWER_RE = re.compile(r"ANSWER:\s*(-?\d+)\s*$")


@scorer("fake")
def fake_scorer(
    results: list[dict[str, Any]], options: dict[str, Any], ctx: TaskContext
) -> list[dict[str, Any]]:
    """Options: key_file, key_sha256 (in RELAYFLOW_BENCH_DATA_DIR), pending_benchmarks,
    seconds (simulated scoring time, so crash tests can kill the scoring worker mid-score)."""
    time.sleep(float(options.get("seconds", 0)))
    key = data.load_json(str(options["key_file"]), str(options["key_sha256"]))
    if not isinstance(key, dict) or key.get("format") != KEY_FORMAT:
        raise PermanentTaskError(f"key file must have format {KEY_FORMAT!r}")
    answers: dict[str, str] = key["answers"]
    pending = set(options.get("pending_benchmarks", []))
    scores = []
    for r in results:
        base = {"model": r["model"], "item_id": r["item_id"], "benchmark": r["benchmark"]}
        if r["benchmark"] in pending:
            scores.append(base | {"status": PENDING, "correct": None, "detail": {}})
            continue
        m = ANSWER_RE.search(str(r["raw"].get("final_text", "")).strip())
        if m is None:
            scores.append(base | {"status": "NO_ANSWER", "correct": False, "detail": {}})
            continue
        correct = m.group(1) == str(answers[r["item_id"]])
        scores.append(
            base
            | {
                "status": "CORRECT" if correct else "INCORRECT",
                "correct": correct,
                "detail": {"extracted": m.group(1)},
            }
        )
    return scores
