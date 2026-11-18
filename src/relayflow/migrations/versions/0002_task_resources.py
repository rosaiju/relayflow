"""Spec v1.3: task resources and groups, worker resources.

* tasks.resource        - only a worker holding this resource may claim the task (NULL = any)
* tasks.affinity_group  - a worker prefers the group it ran last (e.g. the loaded model)
* workers.resources     - what the worker holds (for the dashboard)

Revision ID: 0002
Revises: 0001
Create Date: 2026-11-18
"""

from __future__ import annotations

from alembic import op

revision = "0002"
down_revision = "0001"
branch_labels = None
depends_on = None


UPGRADE_SQL = r"""
ALTER TABLE tasks ADD COLUMN resource text
    CHECK (resource IS NULL OR resource ~ '^[a-z0-9][a-z0-9._-]{0,39}$');
ALTER TABLE tasks ADD COLUMN affinity_group text
    CHECK (affinity_group IS NULL OR length(affinity_group) BETWEEN 1 AND 100);
ALTER TABLE workers ADD COLUMN resources text[] NOT NULL DEFAULT '{}';
"""

DOWNGRADE_SQL = r"""
ALTER TABLE workers DROP COLUMN IF EXISTS resources;
ALTER TABLE tasks DROP COLUMN IF EXISTS affinity_group;
ALTER TABLE tasks DROP COLUMN IF EXISTS resource;
"""


def upgrade() -> None:
    op.execute(UPGRADE_SQL)


def downgrade() -> None:
    op.execute(DOWNGRADE_SQL)
