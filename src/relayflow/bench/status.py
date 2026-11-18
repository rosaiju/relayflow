"""Read-only progress of a benchmark run (used by the CLI; later by the API and dashboard)."""

from __future__ import annotations

from typing import Any
from uuid import UUID

from sqlalchemy import Engine, text

from relayflow.engine.errors import RunNotFound

STATUSES = ("pending", "queued", "running", "succeeded", "failed", "blocked", "cancelled")


def bench_status(engine: Engine, run_id: UUID) -> dict[str, Any]:
    with engine.connect() as conn:
        run = (
            conn.execute(
                text(
                    "SELECT id, workflow_name, status, error, created_at, finished_at, input "
                    "FROM runs WHERE id = :id"
                ),
                {"id": run_id},
            )
            .mappings()
            .first()
        )
        if run is None or "benchmark" not in (run["input"] or {}):
            raise RunNotFound(f"benchmark run {run_id} not found")
        bench = run["input"]["benchmark"]
        counts: dict[str, dict[str, int]] = {
            m["key"]: dict.fromkeys(STATUSES, 0) for m in bench["models"]
        }
        for r in conn.execute(
            text(
                "SELECT affinity_group AS model, status, count(*) AS n FROM tasks "
                "WHERE run_id = :id AND task_type = 'bench.generate' "
                "GROUP BY affinity_group, status"
            ),
            {"id": run_id},
        ):
            counts[r.model][r.status] = r.n
        stored = {
            r.model: r.n
            for r in conn.execute(
                text(
                    "SELECT model, count(*) AS n FROM bench_results WHERE run_id = :id "
                    "GROUP BY model"
                ),
                {"id": run_id},
            )
        }
        running = [
            dict(r)
            for r in conn.execute(
                text(
                    "SELECT t.affinity_group AS model, t.input->'params'->>'item_id' AS item_id, "
                    "t.resource, a.worker_id, a.attempt_number, a.started_at "
                    "FROM tasks t JOIN attempts a ON a.id = t.current_attempt_id "
                    "WHERE t.run_id = :id AND t.status = 'running' ORDER BY a.started_at"
                ),
                {"id": run_id},
            ).mappings()
        ]
        score_task = (
            conn.execute(
                text(
                    "SELECT status, output, last_error FROM tasks "
                    "WHERE run_id = :id AND task_type = 'bench.score'"
                ),
                {"id": run_id},
            )
            .mappings()
            .first()
        )
        scores = {
            (r.model, r.status): r.n
            for r in conn.execute(
                text(
                    "SELECT model, status, count(*) AS n FROM bench_scores WHERE run_id = :id "
                    "GROUP BY model, status"
                ),
                {"id": run_id},
            )
        }
    models = []
    for m in bench["models"]:
        c = counts[m["key"]]
        total = sum(c.values())
        models.append(
            {
                "model": m["key"],
                "resource": m["resource"],
                "total": total,
                "done": c["succeeded"],
                "failed": c["failed"],
                "running": c["running"],
                "remaining": total - c["succeeded"] - c["failed"] - c["cancelled"],
                "results_stored": stored.get(m["key"], 0),
                "scores": {s: n for (model, s), n in scores.items() if model == m["key"]},
            }
        )
    return {
        "run_id": str(run["id"]),
        "benchmark": bench["name"],
        "status": run["status"],
        "error": run["error"],
        "created_at": run["created_at"].isoformat(),
        "finished_at": run["finished_at"].isoformat() if run["finished_at"] else None,
        "models": models,
        "running": [r | {"started_at": r["started_at"].isoformat()} for r in running],
        "score_step": dict(score_task) if score_task else None,
    }
