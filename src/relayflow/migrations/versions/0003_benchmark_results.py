"""Spec v1.3 section 12: benchmark result tables.

* bench_results - one raw generation result per (run, model, item), written in the same
                  transaction that marks the generation step succeeded
* bench_scores  - one score per (run, model, item), written by the final score step

Revision ID: 0003
Revises: 0002
Create Date: 2026-11-18
"""

from __future__ import annotations

from alembic import op

revision = "0003"
down_revision = "0002"
branch_labels = None
depends_on = None


UPGRADE_SQL = r"""
CREATE TABLE bench_results (
    run_id          uuid NOT NULL REFERENCES runs(id) ON DELETE CASCADE,
    model           text NOT NULL,
    item_id         text NOT NULL,
    task_id         uuid NOT NULL UNIQUE REFERENCES tasks(id) ON DELETE CASCADE,
    attempt_id      uuid NOT NULL UNIQUE REFERENCES attempts(id) ON DELETE CASCADE,
    attempt_number  integer NOT NULL CHECK (attempt_number >= 1),
    benchmark       text NOT NULL,
    worker_id       text NOT NULL,
    resource        text,
    content_sha256  text NOT NULL CHECK (content_sha256 ~ '^[0-9a-f]{64}$'),
    wall_seconds    double precision NOT NULL CHECK (wall_seconds >= 0),
    raw             jsonb NOT NULL,
    created_at      timestamptz NOT NULL DEFAULT now(),
    -- The result idempotency key: run_id + model + item_id. A second write is an error,
    -- never a silent overwrite.
    CONSTRAINT pk_bench_results PRIMARY KEY (run_id, model, item_id)
);

CREATE TABLE bench_scores (
    run_id      uuid NOT NULL,
    model       text NOT NULL,
    item_id     text NOT NULL,
    benchmark   text NOT NULL,
    status      text NOT NULL CHECK (status ~ '^[A-Z_]{1,40}$'),
    correct     boolean,
    detail      jsonb NOT NULL DEFAULT '{}'::jsonb,
    scorer      text NOT NULL,
    task_id     uuid NOT NULL REFERENCES tasks(id) ON DELETE CASCADE,
    created_at  timestamptz NOT NULL DEFAULT now(),
    CONSTRAINT pk_bench_scores PRIMARY KEY (run_id, model, item_id),
    CONSTRAINT fk_bench_scores_result FOREIGN KEY (run_id, model, item_id)
        REFERENCES bench_results (run_id, model, item_id) ON DELETE CASCADE,
    CONSTRAINT ck_bench_scores_pending_has_no_verdict CHECK (
        status <> 'PENDING_SCORING' OR correct IS NULL)
);

-- Results are append-only: nothing may rewrite a recorded generation or score.
CREATE FUNCTION relayflow_reject_bench_update() RETURNS trigger AS $$
BEGIN
    RAISE EXCEPTION '% rows are immutable', TG_TABLE_NAME;
END;
$$ LANGUAGE plpgsql;
CREATE TRIGGER trg_bench_results_immutable BEFORE UPDATE ON bench_results
    FOR EACH ROW EXECUTE FUNCTION relayflow_reject_bench_update();
CREATE TRIGGER trg_bench_scores_immutable BEFORE UPDATE ON bench_scores
    FOR EACH ROW EXECUTE FUNCTION relayflow_reject_bench_update();
"""

DOWNGRADE_SQL = r"""
DROP TABLE IF EXISTS bench_scores;
DROP TABLE IF EXISTS bench_results;
DROP FUNCTION IF EXISTS relayflow_reject_bench_update();
"""


def upgrade() -> None:
    op.execute(UPGRADE_SQL)


def downgrade() -> None:
    op.execute(DOWNGRADE_SQL)
