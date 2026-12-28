"""add connection_count and relevance_score to entity

Revision ID: a7d3e812f4c9
Revises: 9c2a1d74e5b1
Create Date: 2026-12-28 19:05:00.000000

"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision: str = "a7d3e812f4c9"
down_revision: str | Sequence[str] | None = "9c2a1d74e5b1"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Add indexed connection_count and relevance_score columns to entity."""
    op.add_column(
        "entity",
        sa.Column("connection_count", sa.Integer(), nullable=False, server_default="0"),
    )
    op.add_column(
        "entity",
        sa.Column("relevance_score", sa.Float(), nullable=False, server_default="0.0"),
    )
    op.create_index(
        "ix_entity_type_score_id",
        "entity",
        ["type", "relevance_score", "connection_count", "id"],
        unique=False,
    )


def downgrade() -> None:
    """Drop relevance_score and connection_count columns from entity."""
    op.drop_index("ix_entity_type_score_id", table_name="entity")
    op.drop_column("entity", "relevance_score")
    op.drop_column("entity", "connection_count")
