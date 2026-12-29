"""Add batch-materialized homepage feed projection tables and journalist covering index.

Revision ID: u8f3g512j7e0
Revises: t7e2f401i6d9
Create Date: 2026-12-29 16:30:00.000000
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "u8f3g512j7e0"
down_revision: str | Sequence[str] | None = "t7e2f401i6d9"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "person_feed_scope_meta",
        sa.Column("scope_key", sa.String(length=24), nullable=False),
        sa.Column("total_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column(
            "materialized_count", sa.Integer(), nullable=False, server_default="0"
        ),
        sa.Column("updated_at", sa.DateTime(), nullable=False),
        sa.PrimaryKeyConstraint("scope_key"),
    )
    op.create_table(
        "person_feed_scope_rank",
        sa.Column("scope_key", sa.String(length=24), nullable=False),
        sa.Column("rank_order", sa.Integer(), nullable=False),
        sa.Column("person_id", sa.UUID(), nullable=False),
        sa.Column("payload_json", sa.Text(), nullable=False),
        sa.Column("updated_at", sa.DateTime(), nullable=False),
        sa.PrimaryKeyConstraint("scope_key", "rank_order"),
    )
    op.create_index(
        "ix_person_feed_scope_person",
        "person_feed_scope_rank",
        ["person_id"],
        unique=False,
    )
    op.create_index(
        "ix_entity_type_journ_score_id",
        "entity",
        ["type", "is_journalist", "relevance_score", "connection_count", "id"],
        unique=False,
    )


def downgrade() -> None:
    op.drop_index("ix_entity_type_journ_score_id", table_name="entity")
    op.drop_index("ix_person_feed_scope_person", table_name="person_feed_scope_rank")
    op.drop_table("person_feed_scope_rank")
    op.drop_table("person_feed_scope_meta")
