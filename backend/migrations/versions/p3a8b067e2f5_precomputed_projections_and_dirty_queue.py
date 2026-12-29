"""Add precomputed read-projection tables, dirty_work_queue, and connection.smart_rank_score.

Revision ID: p3a8b067e2f5
Revises: o2f7a956d1e4
Create Date: 2026-12-29 12:18:00.000000
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "p3a8b067e2f5"
down_revision: str | Sequence[str] | None = "o2f7a956d1e4"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Create dirty_work_queue, person_feed_projection, event_mention_projection, and smart_rank_score."""
    op.create_table(
        "dirty_work_queue",
        sa.Column("id", sa.UUID(), nullable=False),
        sa.Column("entity_id", sa.UUID(), nullable=True),
        sa.Column("entity_type", sa.String(), nullable=True),
        sa.Column("reason", sa.String(), nullable=False),
        sa.Column("created_at", sa.DateTime(), nullable=False),
        sa.Column("processed_at", sa.DateTime(), nullable=True),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index(
        "ix_dirty_queue_pending",
        "dirty_work_queue",
        ["processed_at", "created_at"],
    )
    op.create_index(
        "ix_dirty_queue_entity_reason",
        "dirty_work_queue",
        ["entity_id", "reason", "processed_at"],
    )

    op.create_table(
        "person_feed_projection",
        sa.Column("person_id", sa.UUID(), nullable=False),
        sa.Column("top_events_json", sa.Text(), nullable=False),
        sa.Column("connection_breakdown_json", sa.Text(), nullable=False),
        sa.Column("event_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("updated_at", sa.DateTime(), nullable=False),
        sa.PrimaryKeyConstraint("person_id"),
    )
    op.create_index(
        "ix_person_feed_proj_updated",
        "person_feed_projection",
        ["updated_at"],
    )

    op.create_table(
        "event_mention_projection",
        sa.Column("event_id", sa.UUID(), nullable=False),
        sa.Column("group_rank", sa.Integer(), nullable=False),
        sa.Column("canonical_connection_id", sa.UUID(), nullable=False),
        sa.Column("canonical_publication_id", sa.UUID(), nullable=False),
        sa.Column(
            "article_copies_count", sa.Integer(), nullable=False, server_default="1"
        ),
        sa.Column("payload_json", sa.Text(), nullable=False),
        sa.Column("updated_at", sa.DateTime(), nullable=False),
        sa.PrimaryKeyConstraint("event_id", "group_rank"),
    )
    op.create_index(
        "ix_event_mention_proj_updated",
        "event_mention_projection",
        ["updated_at"],
    )

    op.add_column(
        "connection",
        sa.Column(
            "smart_rank_score",
            sa.Float(),
            nullable=False,
            server_default="0.0",
        ),
    )
    op.create_index(
        "ix_conn_src_smart",
        "connection",
        ["source_id", "target_type", "smart_rank_score", "effective_at", "id"],
    )


def downgrade() -> None:
    """Drop precomputed projection tables, dirty_work_queue, and smart_rank_score."""
    op.drop_index("ix_conn_src_smart", table_name="connection")
    op.drop_column("connection", "smart_rank_score")
    op.drop_index(
        "ix_event_mention_proj_updated", table_name="event_mention_projection"
    )
    op.drop_table("event_mention_projection")
    op.drop_index("ix_person_feed_proj_updated", table_name="person_feed_projection")
    op.drop_table("person_feed_projection")
    op.drop_index("ix_dirty_queue_entity_reason", table_name="dirty_work_queue")
    op.drop_index("ix_dirty_queue_pending", table_name="dirty_work_queue")
    op.drop_table("dirty_work_queue")
