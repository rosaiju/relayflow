"""Worker registry rows (for dashboard health only; ownership lives in attempts)."""

from __future__ import annotations

from collections.abc import Sequence

from sqlalchemy import Connection, Engine, text


def register_worker(
    engine: Engine,
    *,
    worker_id: str,
    name: str,
    hostname: str,
    pid: int,
    concurrency: int,
    resources: Sequence[str] = (),
) -> None:
    with engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO workers (id, name, hostname, pid, concurrency, status, resources) "
                "VALUES (:id, :name, :host, :pid, :c, 'active', CAST(:res AS text[])) "
                "ON CONFLICT (id) DO UPDATE SET status = 'active', last_heartbeat_at = now()"
            ),
            {
                "id": worker_id,
                "name": name,
                "host": hostname,
                "pid": pid,
                "c": concurrency,
                "res": sorted(resources),
            },
        )


def worker_heartbeat(engine: Engine, *, worker_id: str, in_flight: int, status: str) -> None:
    with engine.begin() as conn:
        conn.execute(
            text(
                "UPDATE workers SET last_heartbeat_at = now(), in_flight = :n, status = :s, "
                "stopped_at = CASE WHEN :s = 'stopped' THEN now() END WHERE id = :id"
            ),
            {"id": worker_id, "n": in_flight, "s": status},
        )


def resource_lock_key(resource: str) -> str:
    return f"relayflow-resource:{resource}"


def try_lock_resource(conn: Connection, resource: str) -> bool:
    """Session-level advisory lock: held while `conn` stays open, released by PostgreSQL
    when the connection closes (including when the worker process is killed)."""
    return bool(
        conn.execute(
            text("SELECT pg_try_advisory_lock(hashtextextended(:k, 0))"),
            {"k": resource_lock_key(resource)},
        ).scalar()
    )
