"""Task types bench.generate and bench.score (spec section 12)."""

from __future__ import annotations

import hashlib
import json
import time
from collections import Counter
from typing import Any

from sqlalchemy import Connection, RowMapping, text

from relayflow.bench import backends, data, scorers
from relayflow.bench.backends import LoadInfo, ModelOutOfMemory
from relayflow.definitions import canonical_json
from relayflow.tasks.registry import (
    HandlerResult,
    PermanentTaskError,
    TaskContext,
    register_shutdown_hook,
    task_type,
)

MAX_RAW_BYTES = 8 * 1024 * 1024

register_shutdown_hook(backends.shutdown_all)


def item_seed(base: int, item_id: str) -> int:
    return int(hashlib.sha256(f"{base}|{item_id}".encode()).hexdigest()[:8], 16)


def content_sha256(raw: dict[str, Any]) -> str:
    """Identity of a generation's content (not its timings), for comparing runs."""
    content = {"reasoning_text": raw.get("reasoning_text"), "final_text": raw.get("final_text")}
    return hashlib.sha256(canonical_json(content).encode()).hexdigest()


def _record_event(ctx: TaskContext, kind: str, message: str, payload: dict[str, Any]) -> None:
    """Informational event in its own short transaction (not part of any state change)."""
    if ctx.db is None:
        return
    with ctx.db.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO events (run_id, task_key, worker_id, kind, message, data) "
                "VALUES (:r, :k, :w, :kind, :m, CAST(:d AS jsonb))"
            ),
            {
                "r": ctx.run_id,
                "k": ctx.task_key,
                "w": ctx.worker_id,
                "kind": kind,
                "m": message,
                "d": json.dumps(payload),
            },
        )


def _inject_fault(ctx: TaskContext, faults: dict[str, Any], item_id: str) -> None:
    if not ctx.fault_injection_enabled or not faults:
        return
    n = ctx.attempt_number
    if n in faults.get("oom", {}).get(item_id, []):
        raise ModelOutOfMemory(f"CUDA error: out of memory (injected, attempt {n})")
    if n in faults.get("error", {}).get(item_id, []):
        raise RuntimeError(f"injected transient error (attempt {n})")
    if n in faults.get("hang", {}).get(item_id, []):
        ctx.sleep(10**9)  # until the step's timeout or a cancel stops it


@task_type("bench.generate")
def generate(ctx: TaskContext, task_input: dict[str, Any]) -> HandlerResult:
    bench = task_input["run_input"]["benchmark"]
    model, item_id = task_input["params"]["model"], task_input["params"]["item_id"]
    if ctx.resource is None:
        raise PermanentTaskError("bench.generate needs a task resource (e.g. gpu0)")
    item = data.load_items(bench["items"])[item_id]
    model_entry = next(m for m in bench["models"] if m["key"] == model)
    seed = item_seed(int(bench["generation"]["seed"]), item_id)

    def loaded(info: LoadInfo) -> None:
        _record_event(
            ctx,
            "model_loaded",
            f"{info.model} loaded on {ctx.resource} in {info.seconds:.2f}s",
            {"model": info.model, "resource": ctx.resource, "seconds": info.seconds} | info.detail,
        )

    host = backends.host_for(ctx.resource)
    t0 = time.monotonic()
    with host.use(
        ctx,
        bench["backend"]["name"],
        bench["backend"]["options"],
        model,
        model_entry.get("options", {}),
        on_load=loaded,
    ) as backend:
        _inject_fault(ctx, bench.get("faults", {}), item_id)
        raw = backend.generate(ctx, item, seed=seed)
    wall = time.monotonic() - t0
    ctx.check()  # do not report a result after a cancel / timeout / lost lease
    if not isinstance(raw, dict) or not isinstance(raw.get("final_text"), str):
        raise PermanentTaskError("backend returned no final_text")
    encoded = json.dumps(raw, ensure_ascii=False)
    if len(encoded.encode()) > MAX_RAW_BYTES:
        raise PermanentTaskError(f"raw output exceeds {MAX_RAW_BYTES} bytes")
    digest = content_sha256(raw)

    def store(conn: Connection, run: RowMapping, task: RowMapping, attempt: RowMapping) -> None:
        conn.execute(
            text(
                "INSERT INTO bench_results (run_id, model, item_id, task_id, attempt_id, "
                "attempt_number, benchmark, worker_id, resource, content_sha256, wall_seconds, "
                "raw) VALUES (:run, :model, :item, :task, :attempt, :n, :bench, :worker, "
                ":resource, :sha, :wall, CAST(:raw AS jsonb))"
            ),
            {
                "run": run["id"],
                "model": model,
                "item": item_id,
                "task": task["id"],
                "attempt": attempt["id"],
                "n": attempt["attempt_number"],
                "bench": item.benchmark,
                "worker": attempt["worker_id"],
                "resource": task["resource"],
                "sha": digest,
                "wall": round(wall, 3),
                "raw": encoded,
            },
        )

    return HandlerResult(
        output={"model": model, "item_id": item_id, "content_sha256": digest},
        on_complete=store,
    )


@task_type("bench.score")
def score(ctx: TaskContext, task_input: dict[str, Any]) -> HandlerResult:
    bench = task_input["run_input"]["benchmark"]
    expected = {(o["model"], o["item_id"]) for o in task_input["deps"].values()}
    if ctx.db is None:
        raise PermanentTaskError("bench.score needs database access")
    with ctx.db.connect() as conn:
        rows = [
            {"model": r.model, "item_id": r.item_id, "benchmark": r.benchmark, "raw": r.raw}
            for r in conn.execute(
                text(
                    "SELECT model, item_id, benchmark, raw FROM bench_results "
                    "WHERE run_id = :r ORDER BY model, item_id"
                ),
                {"r": ctx.run_id},
            )
        ]
    found = {(r["model"], r["item_id"]) for r in rows}
    if found != expected:
        raise PermanentTaskError(
            f"stored results do not match generation steps: {len(found)} vs {len(expected)}"
        )
    ctx.check()
    name = bench["scorer"]["name"]
    scores = scorers.get_scorer(name)(rows, bench["scorer"].get("options", {}), ctx)
    ctx.check()
    if {(s["model"], s["item_id"]) for s in scores} != expected or len(scores) != len(expected):
        raise PermanentTaskError("scorer did not return exactly one score per result")

    def store(conn: Connection, run: RowMapping, task: RowMapping, attempt: RowMapping) -> None:
        conn.execute(
            text(
                "INSERT INTO bench_scores (run_id, model, item_id, benchmark, status, correct, "
                "detail, scorer, task_id) VALUES (:run, :model, :item, :bench, :status, "
                ":correct, CAST(:detail AS jsonb), :scorer, :task)"
            ),
            [
                {
                    "run": run["id"],
                    "model": s["model"],
                    "item": s["item_id"],
                    "bench": s["benchmark"],
                    "status": s["status"],
                    "correct": s["correct"],
                    "detail": json.dumps(s.get("detail") or {}),
                    "scorer": name,
                    "task": task["id"],
                }
                for s in scores
            ],
        )

    summary: dict[str, dict[str, int]] = {}
    for s in scores:
        c = summary.setdefault(s["model"], Counter())
        c[s["status"]] += 1
    return HandlerResult(
        output={"scorer": name, "by_model": {m: dict(c) for m, c in summary.items()}},
        on_complete=store,
    )
