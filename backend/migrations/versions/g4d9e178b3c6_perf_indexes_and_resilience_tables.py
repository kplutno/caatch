"""add entity_alias, pipeline_run tables and covering performance indexes

Revision ID: g4d9e178b3c6
Revises: f3c8d067a2b5
Create Date: 2026-12-28 21:20:00.000000

"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

# revision identifiers, used by Alembic.
revision: str = "g4d9e178b3c6"
down_revision: str | Sequence[str] | None = "f3c8d067a2b5"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Create entity_alias & pipeline_run tables plus covering indexes for fast feed/detail queries."""
    op.create_table(
        "entity_alias",
        sa.Column("alias_id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("canonical_id", postgresql.UUID(as_uuid=True), nullable=False),
        sa.Column("entity_type", sa.String(), nullable=False),
        sa.Column("reason", sa.String(), nullable=False, server_default="dedup_merge"),
        sa.Column("merged_at", sa.DateTime(), nullable=False),
    )
    op.create_index(
        "ix_entity_alias_canonical", "entity_alias", ["canonical_id"], unique=False
    )
    op.create_index(
        "ix_entity_alias_type", "entity_alias", ["entity_type"], unique=False
    )

    op.create_table(
        "pipeline_run",
        sa.Column("id", postgresql.UUID(as_uuid=True), primary_key=True),
        sa.Column("pipeline_name", sa.String(), nullable=False),
        sa.Column("status", sa.String(), nullable=False, server_default="running"),
        sa.Column("started_at", sa.DateTime(), nullable=False),
        sa.Column("finished_at", sa.DateTime(), nullable=True),
        sa.Column("duration_ms", sa.Float(), nullable=True),
        sa.Column("summary_json", sa.Text(), nullable=True),
        sa.Column("error_message", sa.Text(), nullable=True),
    )
    op.create_index(
        "ix_pipeline_run_name_started",
        "pipeline_run",
        ["pipeline_name", "started_at"],
        unique=False,
    )
    op.create_index("ix_pipeline_run_status", "pipeline_run", ["status"], unique=False)

    # High-impact covering indexes for People Feed, Geo filters, Windowed Top-N connections & Wikipedia lookup
    op.create_index(
        "ix_entity_type_score",
        "entity",
        ["type", "relevance_score", "connection_count", "id"],
        unique=False,
    )
    op.create_index(
        "ix_entity_type_country_score",
        "entity",
        ["type", "country_code", "relevance_score", "id"],
        unique=False,
    )
    op.create_index(
        "ix_connection_src_fresh_weight",
        "connection",
        ["source_id", "freshness", "weight", "target_id"],
        unique=False,
    )
    op.create_index(
        "ix_connection_dst_fresh_weight",
        "connection",
        ["target_id", "freshness", "weight", "source_id"],
        unique=False,
    )
    op.create_index(
        "ix_source_target_name",
        "source_reference",
        ["target_id", "target_type", "source_name"],
        unique=False,
    )


def downgrade() -> None:
    """Drop covering performance indexes and resilience tables."""
    op.drop_index("ix_source_target_name", table_name="source_reference")
    op.drop_index("ix_connection_dst_fresh_weight", table_name="connection")
    op.drop_index("ix_connection_src_fresh_weight", table_name="connection")
    op.drop_index("ix_entity_type_country_score", table_name="entity")
    op.drop_index("ix_entity_type_score", table_name="entity")
    op.drop_index("ix_pipeline_run_status", table_name="pipeline_run")
    op.drop_index("ix_pipeline_run_name_started", table_name="pipeline_run")
    op.drop_table("pipeline_run")
    op.drop_index("ix_entity_alias_type", table_name="entity_alias")
    op.drop_index("ix_entity_alias_canonical", table_name="entity_alias")
    op.drop_table("entity_alias")
