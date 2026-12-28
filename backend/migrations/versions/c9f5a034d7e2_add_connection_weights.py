"""add persisted freshness, weight, and weight_updated_at columns to connection

Revision ID: c9f5a034d7e2
Revises: b8e4f923c6d1
Create Date: 2026-12-28 20:00:00.000000

"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision: str = "c9f5a034d7e2"
down_revision: str | Sequence[str] | None = "b8e4f923c6d1"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Add link freshness/weight columns and covering indexes to connection."""
    op.add_column(
        "connection",
        sa.Column("freshness", sa.Float(), nullable=False, server_default="0.0"),
    )
    op.add_column(
        "connection",
        sa.Column("weight", sa.Float(), nullable=False, server_default="0.0"),
    )
    op.add_column(
        "connection",
        sa.Column("weight_updated_at", sa.DateTime(), nullable=True),
    )
    op.create_index(
        "ix_connection_source_weight",
        "connection",
        ["source_id", "weight", "id"],
        unique=False,
    )
    op.create_index(
        "ix_connection_target_weight",
        "connection",
        ["target_id", "weight", "id"],
        unique=False,
    )
    op.create_index(
        "ix_connection_weight_updated_at",
        "connection",
        ["weight_updated_at", "id"],
        unique=False,
    )


def downgrade() -> None:
    """Drop link weight columns and indexes from connection."""
    op.drop_index("ix_connection_weight_updated_at", table_name="connection")
    op.drop_index("ix_connection_target_weight", table_name="connection")
    op.drop_index("ix_connection_source_weight", table_name="connection")
    op.drop_column("connection", "weight_updated_at")
    op.drop_column("connection", "weight")
    op.drop_column("connection", "freshness")
