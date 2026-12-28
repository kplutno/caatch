"""Add EXPLAIN-ANALYZE-driven covering indexes for zero-full-scan People Feed & ATTENDED windowing.

Revision ID: i6f1a390d5e8
Revises: h5e0f289c4d7
Create Date: 2026-12-28 21:45:00.000000
"""

from collections.abc import Sequence

from alembic import op

revision: str = "i6f1a390d5e8"
down_revision: str | Sequence[str] | None = "h5e0f289c4d7"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Create covering indexes verified via CockroachDB EXPLAIN ANALYZE."""
    # Enables index-only reverse scan for scoped People Feed (Europe / US / Poland)
    op.create_index(
        "ix_entity_type_country_score_cc",
        "entity",
        ["type", "country_code", "relevance_score", "connection_count", "id"],
        unique=False,
    )
    # Enables index-only windowed Top-K for person -[ATTENDED]-> event (0 connection_pkey lookups!)
    op.create_index(
        "ix_connection_src_label_fresh",
        "connection",
        ["source_id", "label", "freshness", "weight", "target_id"],
        unique=False,
    )


def downgrade() -> None:
    """Drop EXPLAIN-ANALYZE covering indexes."""
    op.drop_index("ix_connection_src_label_fresh", table_name="connection")
    op.drop_index("ix_entity_type_country_score_cc", table_name="entity")
