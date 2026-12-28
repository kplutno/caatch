"""add entity_vector and entity_similarity tables for people similarity pipeline

Revision ID: d1a6b845e9f3
Revises: c9f5a034d7e2
Create Date: 2026-12-28 20:10:00.000000

"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

# revision identifiers, used by Alembic.
revision: str = "d1a6b845e9f3"
down_revision: str | Sequence[str] | None = "c9f5a034d7e2"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Create entity_vector and entity_similarity tables with covering indexes."""
    op.create_table(
        "entity_vector",
        sa.Column(
            "entity_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("entity.id", ondelete="CASCADE"),
            primary_key=True,
        ),
        sa.Column("vector_dim", sa.Integer(), nullable=False, server_default="128"),
        sa.Column("vector_json", sa.Text(), nullable=False),
        sa.Column("norm", sa.Float(), nullable=False, server_default="1.0"),
        sa.Column("feature_count", sa.Integer(), nullable=False, server_default="0"),
        sa.Column(
            "vector_version",
            sa.String(),
            nullable=False,
            server_default="hybrid_v1",
        ),
        sa.Column("updated_at", sa.DateTime(), nullable=False),
    )
    op.create_index(
        "ix_entity_vector_version_updated",
        "entity_vector",
        ["vector_version", "updated_at"],
        unique=False,
    )

    op.create_table(
        "entity_similarity",
        sa.Column(
            "source_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("entity.id", ondelete="CASCADE"),
            primary_key=True,
        ),
        sa.Column(
            "target_id",
            postgresql.UUID(as_uuid=True),
            sa.ForeignKey("entity.id", ondelete="CASCADE"),
            primary_key=True,
        ),
        sa.Column("score", sa.Float(), nullable=False, server_default="0.0"),
        sa.Column("graph_score", sa.Float(), nullable=False, server_default="0.0"),
        sa.Column("text_score", sa.Float(), nullable=False, server_default="0.0"),
        sa.Column("geo_score", sa.Float(), nullable=False, server_default="0.0"),
        sa.Column("shared_events", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("shared_orgs", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("shared_places", sa.Integer(), nullable=False, server_default="0"),
        sa.Column("reasons_json", sa.Text(), nullable=True),
        sa.Column("updated_at", sa.DateTime(), nullable=False),
    )
    op.create_index(
        "ix_entity_similarity_source_score",
        "entity_similarity",
        ["source_id", "score", "target_id"],
        unique=False,
    )


def downgrade() -> None:
    """Drop entity_similarity and entity_vector tables."""
    op.drop_index("ix_entity_similarity_source_score", table_name="entity_similarity")
    op.drop_table("entity_similarity")
    op.drop_index("ix_entity_vector_version_updated", table_name="entity_vector")
    op.drop_table("entity_vector")
