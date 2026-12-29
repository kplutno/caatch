"""Add All-tab revscan indexes, covering source_reference index, and drop redundant connection indexes.

Revision ID: l9c4d623a8b1
Revises: k8b3c512f7a0
Create Date: 2026-12-29 10:00:00.000000
"""

from collections.abc import Sequence

from alembic import op
from sqlalchemy import inspect, text

revision: str = "l9c4d623a8b1"
down_revision: str | Sequence[str] | None = "k8b3c512f7a0"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None

_REDUNDANT_CONNECTION_INDEXES = (
    "ix_connection_source_id",
    "ix_connection_target_id",
    "ix_connection_source_weight",
    "ix_connection_target_weight",
    "ix_connection_src_fresh_weight",
    "ix_connection_dst_fresh_weight",
)


def upgrade() -> None:
    """Create revscan All-tab & covering source indexes; drop redundant write-amplifying indexes."""
    bind = op.get_bind()
    dialect = bind.dialect.name

    # 1. All-tab revscan indexes (source_id/target_id without target_type/source_type prefix)
    op.create_index(
        "ix_conn_src_all",
        "connection",
        ["source_id", "weight", "freshness", "effective_at", "id"],
        unique=False,
    )
    op.create_index(
        "ix_conn_dst_all",
        "connection",
        ["target_id", "weight", "freshness", "effective_at", "id"],
        unique=False,
    )

    # 2. Covering index on source_reference for zero-PK-lookup provenance hydration
    if dialect == "cockroachdb":
        bind.execute(
            text(
                """
                CREATE INDEX IF NOT EXISTS ix_source_target_cov
                ON source_reference (target_id, source_name, url)
                STORING (
                    target_type, external_id, title, revision_id,
                    published_at, source_updated_at, fetched_at
                )
                """
            )
        )
    elif dialect == "postgresql":
        bind.execute(
            text(
                """
                CREATE INDEX IF NOT EXISTS ix_source_target_cov
                ON source_reference (target_id, source_name, url)
                INCLUDE (
                    target_type, external_id, title, revision_id,
                    published_at, source_updated_at, fetched_at
                )
                """
            )
        )
    else:
        op.create_index(
            "ix_source_target_cov",
            "source_reference",
            ["target_id", "source_name", "url"],
            unique=False,
        )

    # 3. Drop redundant/superseded indexes on connection to reduce UPDATE write amplification
    existing_conn_indexes = {
        idx["name"]
        for idx in inspect(bind).get_indexes("connection")
        if idx.get("name")
    }
    for idx_name in _REDUNDANT_CONNECTION_INDEXES:
        if dialect in {"cockroachdb", "postgresql"}:
            bind.execute(text(f"DROP INDEX IF EXISTS {idx_name}"))
        elif idx_name in existing_conn_indexes:
            op.drop_index(idx_name, table_name="connection")


def downgrade() -> None:
    """Restore previous connection indexes and remove new covering indexes."""
    op.create_index(
        "ix_connection_source_id", "connection", ["source_id"], unique=False
    )
    op.create_index(
        "ix_connection_target_id", "connection", ["target_id"], unique=False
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

    op.drop_index("ix_source_target_cov", table_name="source_reference")
    op.drop_index("ix_conn_dst_all", table_name="connection")
    op.drop_index("ix_conn_src_all", table_name="connection")
