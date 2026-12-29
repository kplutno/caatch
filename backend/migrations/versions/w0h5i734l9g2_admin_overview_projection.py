"""Add 1-row batch-precomputed `admin_overview_projection` table for sub-15ms `/api/admin/overview`.

Revision ID: w0h5i734l9g2
Revises: v9g4h623k8f1
Create Date: 2026-12-29 17:15:00.000000
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "w0h5i734l9g2"
down_revision: str | Sequence[str] | None = "v9g4h623k8f1"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "admin_overview_projection",
        sa.Column("id", sa.Integer(), nullable=False),
        sa.Column("graph_json", sa.Text(), nullable=False, server_default="{}"),
        sa.Column(
            "media_distribution_json", sa.Text(), nullable=False, server_default="{}"
        ),
        sa.Column("updated_at", sa.DateTime(), nullable=False),
        sa.PrimaryKeyConstraint("id"),
    )


def downgrade() -> None:
    op.drop_table("admin_overview_projection")
