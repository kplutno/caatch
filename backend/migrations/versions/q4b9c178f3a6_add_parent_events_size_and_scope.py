"""Add parent event hierarchy, size, and scope columns on entity.

Revision ID: q4b9c178f3a6
Revises: p3a8b067e2f5
Create Date: 2026-12-29 13:20:00.000000
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "q4b9c178f3a6"
down_revision: str | Sequence[str] | None = "p3a8b067e2f5"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Add is_parent_event, parent_event_id, event_size, event_scope, and subevent_count."""
    op.add_column(
        "entity",
        sa.Column(
            "is_parent_event",
            sa.Boolean(),
            nullable=False,
            server_default=sa.false(),
        ),
    )
    op.add_column(
        "entity",
        sa.Column("parent_event_id", sa.UUID(), nullable=True),
    )
    op.add_column(
        "entity",
        sa.Column("event_size", sa.String(length=16), nullable=True),
    )
    op.add_column(
        "entity",
        sa.Column("event_scope", sa.String(length=16), nullable=True),
    )
    op.add_column(
        "entity",
        sa.Column(
            "subevent_count",
            sa.Integer(),
            nullable=False,
            server_default="0",
        ),
    )
    op.create_index(
        "ix_entity_parent_event_id",
        "entity",
        ["parent_event_id", "relevance_score", "id"],
    )
    op.create_index(
        "ix_entity_is_parent_event",
        "entity",
        ["type", "is_parent_event", "occurred_at"],
    )


def downgrade() -> None:
    """Drop parent event hierarchy, size, and scope columns."""
    op.drop_index("ix_entity_is_parent_event", table_name="entity")
    op.drop_index("ix_entity_parent_event_id", table_name="entity")
    op.drop_column("entity", "subevent_count")
    op.drop_column("entity", "event_scope")
    op.drop_column("entity", "event_size")
    op.drop_column("entity", "parent_event_id")
    op.drop_column("entity", "is_parent_event")
