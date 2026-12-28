"""unified entity table, covering connection indexes, and source_reference provenance

Revision ID: 8b4e2f91c3a0
Revises: 31435d1081b1
Create Date: 2026-12-28 18:30:00.000000

"""

from collections.abc import Sequence

import sqlalchemy as sa
import sqlmodel
from alembic import op

# revision identifiers, used by Alembic.
revision: str = "8b4e2f91c3a0"
down_revision: str | Sequence[str] | None = "31435d1081b1"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Upgrade to unified entity table, indexed connections, and provenance table."""
    op.create_table(
        "entity",
        sa.Column("id", sa.UUID(), nullable=False),
        sa.Column("type", sqlmodel.sql.sqltypes.AutoString(), nullable=False),
        sa.Column("external_id", sqlmodel.sql.sqltypes.AutoString(), nullable=True),
        sa.Column("name", sqlmodel.sql.sqltypes.AutoString(), nullable=False),
        sa.Column("description", sqlmodel.sql.sqltypes.AutoString(), nullable=True),
        sa.Column("occurred_at", sa.DateTime(), nullable=True),
        sa.Column("ingested_at", sa.DateTime(), nullable=True),
        sa.Column(
            "origin",
            sqlmodel.sql.sqltypes.AutoString(),
            nullable=False,
            server_default="manual",
        ),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index("ix_entity_type", "entity", ["type"], unique=False)
    op.create_index("ix_entity_name", "entity", ["name"], unique=False)
    op.create_index(
        "ix_entity_type_name_id", "entity", ["type", "name", "id"], unique=False
    )
    op.create_index(
        "ix_entity_type_occurred_at_id",
        "entity",
        ["type", "occurred_at", "id"],
        unique=False,
    )
    op.create_index("ix_entity_external_id", "entity", ["external_id"], unique=False)

    # Migrate any pre-existing data from the 4 separate entity tables into `entity`
    for table_name, entity_type in [
        ("person", "person"),
        ("event", "event"),
        ("place", "place"),
        ("organization", "organization"),
    ]:
        op.execute(
            sa.text(
                f"INSERT INTO entity (id, type, name, description, origin) "
                f"SELECT id, '{entity_type}', name, description, 'manual' FROM {table_name}"
            )
        )

    # Optimize `connection` with origin tracking, covering composite indexes, and FKs
    op.add_column(
        "connection",
        sa.Column(
            "origin",
            sqlmodel.sql.sqltypes.AutoString(),
            nullable=False,
            server_default="manual",
        ),
    )
    op.create_index(
        "ix_connection_source_target_label",
        "connection",
        ["source_id", "target_id", "label"],
        unique=False,
    )
    op.create_index(
        "ix_connection_target_source_label",
        "connection",
        ["target_id", "source_id", "label"],
        unique=False,
    )
    op.create_foreign_key(
        "fk_connection_source_entity",
        "connection",
        "entity",
        ["source_id"],
        ["id"],
        ondelete="CASCADE",
    )
    op.create_foreign_key(
        "fk_connection_target_entity",
        "connection",
        "entity",
        ["target_id"],
        ["id"],
        ondelete="CASCADE",
    )

    # Create normalized provenance table
    op.create_table(
        "source_reference",
        sa.Column("id", sa.UUID(), nullable=False),
        sa.Column("target_type", sqlmodel.sql.sqltypes.AutoString(), nullable=False),
        sa.Column("target_id", sa.UUID(), nullable=False),
        sa.Column("source_name", sqlmodel.sql.sqltypes.AutoString(), nullable=False),
        sa.Column("external_id", sqlmodel.sql.sqltypes.AutoString(), nullable=False),
        sa.Column("url", sqlmodel.sql.sqltypes.AutoString(), nullable=False),
        sa.Column("title", sqlmodel.sql.sqltypes.AutoString(), nullable=True),
        sa.Column("revision_id", sqlmodel.sql.sqltypes.AutoString(), nullable=True),
        sa.Column("fetched_at", sa.DateTime(), nullable=False),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index(
        "ix_source_target",
        "source_reference",
        ["target_type", "target_id"],
        unique=False,
    )
    op.create_index(
        "ix_source_lookup",
        "source_reference",
        ["source_name", "external_id"],
        unique=False,
    )

    # CockroachDB / PostgreSQL trigram GIN index for fast ILIKE '%search%' queries
    bind = op.get_bind()
    if bind.dialect.name in {"cockroachdb", "postgresql"}:
        op.execute(
            sa.text(
                "CREATE INDEX IF NOT EXISTS ix_entity_name_trgm "
                "ON entity USING GIN (name gin_trgm_ops)"
            )
        )

    # Drop legacy per-type entity tables
    for table_name in ("person", "event", "place", "organization"):
        op.drop_index(f"ix_{table_name}_name", table_name=table_name)
        op.drop_table(table_name)


def downgrade() -> None:
    """Restore legacy 4 entity tables and drop unified entity + source_reference."""
    for table_name in ("person", "event", "place", "organization"):
        op.create_table(
            table_name,
            sa.Column("name", sqlmodel.sql.sqltypes.AutoString(), nullable=False),
            sa.Column("description", sqlmodel.sql.sqltypes.AutoString(), nullable=True),
            sa.Column("id", sa.UUID(), nullable=False),
            sa.PrimaryKeyConstraint("id"),
        )
        op.create_index(f"ix_{table_name}_name", table_name, ["name"], unique=False)
        op.execute(
            sa.text(
                f"INSERT INTO {table_name} (id, name, description) "
                f"SELECT id, name, description FROM entity WHERE type = '{table_name}'"
            )
        )

    op.drop_index("ix_source_lookup", table_name="source_reference")
    op.drop_index("ix_source_target", table_name="source_reference")
    op.drop_table("source_reference")

    op.drop_constraint("fk_connection_target_entity", "connection", type_="foreignkey")
    op.drop_constraint("fk_connection_source_entity", "connection", type_="foreignkey")
    op.drop_index("ix_connection_target_source_label", table_name="connection")
    op.drop_index("ix_connection_source_target_label", table_name="connection")
    op.drop_column("connection", "origin")

    bind = op.get_bind()
    if bind.dialect.name in {"cockroachdb", "postgresql"}:
        op.execute(sa.text("DROP INDEX IF EXISTS ix_entity_name_trgm"))

    op.drop_index("ix_entity_external_id", table_name="entity")
    op.drop_index("ix_entity_type_occurred_at_id", table_name="entity")
    op.drop_index("ix_entity_type_name_id", table_name="entity")
    op.drop_index("ix_entity_name", table_name="entity")
    op.drop_index("ix_entity_type", table_name="entity")
    op.drop_table("entity")
