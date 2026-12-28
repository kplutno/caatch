"""Denormalize source_type, target_type, and effective_at on connection + covering indexes for sub-50ms Person Detail pagination.

Revision ID: k8b3c512f7a0
Revises: j7a2b401e6f9
Create Date: 2026-12-28 22:58:00.000000
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "k8b3c512f7a0"
down_revision: str | Sequence[str] | None = "j7a2b401e6f9"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Add denormalized endpoint types + effective_at and covering indexes for fast detail paging."""
    op.add_column(
        "connection", sa.Column("source_type", sa.String(length=24), nullable=True)
    )
    op.add_column(
        "connection", sa.Column("target_type", sa.String(length=24), nullable=True)
    )
    op.add_column("connection", sa.Column("effective_at", sa.DateTime(), nullable=True))

    op.create_index(
        "ix_conn_src_fast",
        "connection",
        ["source_id", "target_type", "weight", "freshness", "effective_at", "id"],
        unique=False,
    )
    op.create_index(
        "ix_conn_dst_fast",
        "connection",
        ["target_id", "source_type", "weight", "freshness", "effective_at", "id"],
        unique=False,
    )


def downgrade() -> None:
    """Remove denormalized connection columns and covering detail indexes."""
    op.drop_index("ix_conn_dst_fast", table_name="connection")
    op.drop_index("ix_conn_src_fast", table_name="connection")
    op.drop_column("connection", "effective_at")
    op.drop_column("connection", "target_type")
    op.drop_column("connection", "source_type")
