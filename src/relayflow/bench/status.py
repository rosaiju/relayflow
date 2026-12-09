"""Read-only progress of a benchmark run (CLI, API and dashboard; spec section 12).

Every number comes from persisted state. The time-left estimate uses only measured
generation times (`bench_results.wall_seconds`); when there is nothing to measure it is
None with a reason, never a guess.
"""

from __future__ import annotations

from collections.abc import Mapping
from typing import Any
from uuid import UUID

from sqlalchemy import Engine, text

from relayflow.config import get_settings
from relayflow.engine.errors import RunNotFound

STATUSES = ("pending", "queued", "running", "succeeded", "failed", "blocked", "cancelled")


def estimate_seconds_left(
    remaining: Mapping[str, int], mean_seconds: Mapping[str, float | None], slots: int | None
) -> tuple[float | None, str]:
    """Time left on one resource: sum(remaining x mean measured seconds per item) / slots.

    Assumes the remaining items take as long as the measured ones and the holding worker
    keeps its slot count. Excludes model loads not yet seen, retries and the score step.
    """
    left = {m: n for m, n in remaining.items() if n > 0}
    if not left:
        return 0.0, "no generation steps remaining"
    unmeasured = sorted(m for m in left if mean_seconds.get(m) is None)
    if unmeasured:
        return None, "no finished item yet for " + ", ".join(unmeasured)
    if not slots:
        return None, "no healthy worker holds this resource"
    work = sum(n * float(mean_seconds[m] or 0.0) for m, n in left.items())
    plural = "s" if slots != 1 else ""
    return work / slots, (
        f"{sum(left.values())} remaining x measured mean seconds per item / {slots} slot{plural}"
    )


def list_bench_runs(engine: Engine, *, limit: int = 50) -> list[dict[str, Any]]:
    with engine.connect() as conn:
        rows = conn.execute(
            text(
                "SELECT r.id, r.status, r.created_at, r.finished_at, "
                "r.input->'benchmark'->>'name' AS benchmark, "
                "count(t.id) AS steps_total, "
                "count(t.id) FILTER (WHERE t.status = 'succeeded') AS steps_done, "
                "count(t.id) FILTER (WHERE t.status = 'failed') AS steps_failed "
                "FROM runs r LEFT JOIN tasks t "
                "  ON t.run_id = r.id AND t.task_type = 'bench.generate' "
                "WHERE r.input ? 'benchmark' "
                "GROUP BY r.id ORDER BY r.created_at DESC LIMIT :limit"
            ),
            {"limit": limit},
        ).mappings()
        result = [
            dict(r)
            | {
                "id": str(r["id"]),
                "created_at": r["created_at"].isoformat(),
                "finished_at": r["finished_at"].isoformat() if r["finished_at"] else None,
            }
            for r in rows
        ]
        conn.rollback()
    return result


def bench_status(
    engine: Engine, run_id: UUID, *, lease_seconds: float | None = None
) -> dict[str, Any]:
    if lease_seconds is None:
        lease_seconds = get_settings().lease_seconds
    with engine.connect() as conn:
        run = (
            conn.execute(
                text(
                    "SELECT id, workflow_name, status, error, created_at, finished_at, input, "
                    "now() AS db_now FROM runs WHERE id = :id"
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
        stored: dict[str, tuple[int, float]] = {
            r.model: (r.n, float(r.mean_wall))
            for r in conn.execute(
                text(
                    "SELECT model, count(*) AS n, avg(wall_seconds) AS mean_wall "
                    "FROM bench_results WHERE run_id = :id GROUP BY model"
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
        resource_names = sorted({m["resource"] for m in bench["models"]})
        # A worker registers its resources only after taking their advisory locks (7.1), so a
        # healthy worker listing a resource is the one holding it.
        holders: dict[str, dict[str, Any]] = {}
        for w in conn.execute(
            text(
                "SELECT id, name, concurrency, unnest(resources) AS resource "
                "FROM workers WHERE status = 'active' AND now() - last_heartbeat_at "
                "  <= make_interval(secs => CAST(:lease AS double precision)) "
                "AND resources && CAST(:res AS text[]) ORDER BY last_heartbeat_at DESC"
            ),
            {"lease": lease_seconds, "res": resource_names},
        ).mappings():
            holders.setdefault(
                w["resource"],
                {"id": w["id"], "name": w["name"], "concurrency": w["concurrency"]},
            )
        last_load: dict[str, dict[str, Any]] = {}
        for e in conn.execute(
            text(
                "SELECT DISTINCT ON (data->>'resource') data->>'resource' AS resource, "
                "data->>'model' AS model, (data->>'seconds')::float AS seconds, worker_id, "
                "created_at FROM events WHERE run_id = :id AND kind = 'model_loaded' "
                "ORDER BY data->>'resource', id DESC"
            ),
            {"id": run_id},
        ).mappings():
            last_load[e["resource"]] = {
                "model": e["model"],
                "seconds": e["seconds"],
                "worker_id": e["worker_id"],
                "at": e["created_at"].isoformat(),
            }
        conn.rollback()

    models = []
    for m in bench["models"]:
        c = counts[m["key"]]
        total = sum(c.values())
        n_stored, mean_wall = stored.get(m["key"], (0, None))
        models.append(
            {
                "model": m["key"],
                "resource": m["resource"],
                "total": total,
                "done": c["succeeded"],
                "failed": c["failed"],
                "running": c["running"],
                "remaining": total - c["succeeded"] - c["failed"] - c["cancelled"],
                "results_stored": n_stored,
                "mean_wall_seconds": mean_wall,
                "scores": {s: n for (model, s), n in scores.items() if model == m["key"]},
            }
        )
    running_out = [r | {"started_at": r["started_at"].isoformat()} for r in running]
    resources = []
    for name in resource_names:
        here = [m for m in models if m["resource"] == name]
        worker = holders.get(name)
        eta, basis = estimate_seconds_left(
            {m["model"]: m["remaining"] for m in here},
            {m["model"]: m["mean_wall_seconds"] for m in here},
            worker["concurrency"] if worker else None,
        )
        resources.append(
            {
                "resource": name,
                "models": [m["model"] for m in here],
                "worker": worker,
                "last_model_loaded": last_load.get(name),
                "running": [r for r in running_out if r["resource"] == name],
                "eta_seconds": eta,
                "eta_basis": basis,
            }
        )
    etas = [r["eta_seconds"] for r in resources]
    return {
        "run_id": str(run["id"]),
        "benchmark": bench["name"],
        "status": run["status"],
        "error": run["error"],
        "created_at": run["created_at"].isoformat(),
        "finished_at": run["finished_at"].isoformat() if run["finished_at"] else None,
        "db_now": run["db_now"].isoformat(),
        "models": models,
        "resources": resources,
        # Resources run in parallel. Unknown if any resource's estimate is unknown.
        "eta_seconds": None if None in etas else max(etas, default=0.0),
        "running": running_out,
        "score_step": dict(score_task) if score_task else None,
    }
