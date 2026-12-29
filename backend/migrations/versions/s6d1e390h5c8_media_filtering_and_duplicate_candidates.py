"""Add media filtering columns, duplicate person review candidates, pipeline error tracebacks, and FK/bio indexes.

Revision ID: s6d1e390h5c8
Revises: r5c0d289g4b7
Create Date: 2026-12-29 15:55:00.000000
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "s6d1e390h5c8"
down_revision: str | Sequence[str] | None = "r5c0d289g4b7"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def _col_names(inspector: sa.Inspector, table: str) -> set[str]:
    return {c["name"] for c in inspector.get_columns(table)}


def _idx_names(inspector: sa.Inspector, table: str) -> set[str]:
    return {i["name"] for i in inspector.get_indexes(table) if i.get("name")}


def upgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    tables = set(inspector.get_table_names())

    # 1. Media outlet filtering & publication counts
    if "media_outlet" in tables:
        mo_cols = _col_names(inspector, "media_outlet")
        if "is_filtered_out" not in mo_cols:
            op.add_column(
                "media_outlet",
                sa.Column(
                    "is_filtered_out",
                    sa.Boolean(),
                    nullable=False,
                    server_default=sa.false(),
                ),
            )
        if "publication_count" not in mo_cols:
            op.add_column(
                "media_outlet",
                sa.Column(
                    "publication_count",
                    sa.BigInteger(),
                    nullable=False,
                    server_default="0",
                ),
            )
        mo_idxs = _idx_names(inspector, "media_outlet")
        if "ix_media_outlet_is_filtered_out" not in mo_idxs:
            op.create_index(
                "ix_media_outlet_is_filtered_out",
                "media_outlet",
                ["is_filtered_out"],
                unique=False,
            )

    # 2. Entity publication UI-visibility flag + fast missing-bio & media-hidden indexes
    if "entity" in tables:
        ent_cols = _col_names(inspector, "entity")
        if "media_hidden" not in ent_cols:
            op.add_column(
                "entity",
                sa.Column(
                    "media_hidden",
                    sa.Boolean(),
                    nullable=False,
                    server_default=sa.false(),
                ),
            )
        ent_idxs = _idx_names(inspector, "entity")
        if "ix_entity_person_missing_bio_conn" not in ent_idxs:
            op.create_index(
                "ix_entity_person_missing_bio_conn",
                "entity",
                ["type", "connection_count", "relevance_score", "id"],
                unique=False,
            )
        if "ix_entity_pub_media_hidden" not in ent_idxs:
            op.create_index(
                "ix_entity_pub_media_hidden",
                "entity",
                ["type", "media_hidden", "published_at"],
                unique=False,
            )

    # 3. Missing FK cascade index on entity_similarity.target_id (prevents full scan on entity delete)
    if "entity_similarity" in tables:
        es_idxs = _idx_names(inspector, "entity_similarity")
        if "ix_entity_similarity_target_id" not in es_idxs:
            op.create_index(
                "ix_entity_similarity_target_id",
                "entity_similarity",
                ["target_id"],
                unique=False,
            )

    # 4. Pipeline run stack trace column for Kibana & Admin debugging
    if "pipeline_run" in tables:
        pr_cols = _col_names(inspector, "pipeline_run")
        if "error_traceback" not in pr_cols:
            op.add_column(
                "pipeline_run",
                sa.Column("error_traceback", sa.Text(), nullable=True),
            )

    # 5. Embedding-discovered duplicate person review candidates
    if "person_duplicate_candidate" not in tables:
        op.create_table(
            "person_duplicate_candidate",
            sa.Column("id", sa.Uuid(), nullable=False),
            sa.Column("person_a_id", sa.Uuid(), nullable=False),
            sa.Column("person_b_id", sa.Uuid(), nullable=False),
            sa.Column(
                "similarity_score", sa.Float(), nullable=False, server_default="0.0"
            ),
            sa.Column(
                "description_similarity",
                sa.Float(),
                nullable=False,
                server_default="0.0",
            ),
            sa.Column(
                "name_similarity", sa.Float(), nullable=False, server_default="0.0"
            ),
            sa.Column(
                "shared_neighbors", sa.Integer(), nullable=False, server_default="0"
            ),
            sa.Column("match_reasons_json", sa.Text(), nullable=True),
            sa.Column("status", sa.String(), nullable=False, server_default="pending"),
            sa.Column("merged_into_id", sa.Uuid(), nullable=True),
            sa.Column("reviewed_by_email", sa.String(length=200), nullable=True),
            sa.Column("reviewed_at", sa.DateTime(), nullable=True),
            sa.Column("created_at", sa.DateTime(), nullable=False),
            sa.ForeignKeyConstraint(["person_a_id"], ["entity.id"], ondelete="CASCADE"),
            sa.ForeignKeyConstraint(["person_b_id"], ["entity.id"], ondelete="CASCADE"),
            sa.PrimaryKeyConstraint("id"),
        )
        op.create_index(
            "ix_dup_cand_status_score",
            "person_duplicate_candidate",
            ["status", "similarity_score", "id"],
            unique=False,
        )
        op.create_index(
            "ix_dup_cand_pair",
            "person_duplicate_candidate",
            ["person_a_id", "person_b_id"],
            unique=True,
        )
        op.create_index(
            "ix_dup_cand_person_b",
            "person_duplicate_candidate",
            ["person_b_id"],
            unique=False,
        )


def downgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    tables = set(inspector.get_table_names())

    if "person_duplicate_candidate" in tables:
        op.drop_index("ix_dup_cand_person_b", table_name="person_duplicate_candidate")
        op.drop_index("ix_dup_cand_pair", table_name="person_duplicate_candidate")
        op.drop_index(
            "ix_dup_cand_status_score", table_name="person_duplicate_candidate"
        )
        op.drop_table("person_duplicate_candidate")

    if "pipeline_run" in tables and "error_traceback" in _col_names(
        inspector, "pipeline_run"
    ):
        op.drop_column("pipeline_run", "error_traceback")

    if "entity_similarity" in tables and "ix_entity_similarity_target_id" in _idx_names(
        inspector, "entity_similarity"
    ):
        op.drop_index("ix_entity_similarity_target_id", table_name="entity_similarity")

    if "entity" in tables:
        ent_idxs = _idx_names(inspector, "entity")
        if "ix_entity_pub_media_hidden" in ent_idxs:
            op.drop_index("ix_entity_pub_media_hidden", table_name="entity")
        if "ix_entity_person_missing_bio_conn" in ent_idxs:
            op.drop_index("ix_entity_person_missing_bio_conn", table_name="entity")
        if "media_hidden" in _col_names(inspector, "entity"):
            op.drop_column("entity", "media_hidden")

    if "media_outlet" in tables:
        mo_idxs = _idx_names(inspector, "media_outlet")
        if "ix_media_outlet_is_filtered_out" in mo_idxs:
            op.drop_index("ix_media_outlet_is_filtered_out", table_name="media_outlet")
        mo_cols = _col_names(inspector, "media_outlet")
        if "publication_count" in mo_cols:
            op.drop_column("media_outlet", "publication_count")
        if "is_filtered_out" in mo_cols:
            op.drop_column("media_outlet", "is_filtered_out")
