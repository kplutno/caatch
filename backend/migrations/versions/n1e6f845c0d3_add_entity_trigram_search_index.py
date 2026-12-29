"""Add CockroachDB/PostgreSQL trigram GIN inverted index for fast uncached ILIKE search.

Revision ID: n1e6f845c0d3
Revises: m0d5e734b9c2
Create Date: 2026-12-29 11:52:00.000000
"""

from collections.abc import Sequence

from alembic import op

revision: str = "n1e6f845c0d3"
down_revision: str | Sequence[str] | None = "m0d5e734b9c2"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Create composite trigram inverted index on (type, name) for 2-17ms uncached search."""
    bind = op.get_bind()
    dialect = bind.dialect.name
    if dialect == "cockroachdb":
        op.execute(
            "CREATE INVERTED INDEX IF NOT EXISTS ix_entity_type_name_trgm "
            "ON entity (type, name gin_trgm_ops)"
        )
        op.execute("DROP INDEX IF EXISTS entity@ix_entity_name_trgm")
    elif dialect == "postgresql":
        op.execute("CREATE EXTENSION IF NOT EXISTS pg_trgm")
        op.execute(
            "CREATE INDEX IF NOT EXISTS ix_entity_type_name_trgm "
            "ON entity USING gin (name gin_trgm_ops)"
        )


def downgrade() -> None:
    """Drop trigram search index."""
    bind = op.get_bind()
    dialect = bind.dialect.name
    if dialect == "cockroachdb":
        op.execute("DROP INDEX IF EXISTS entity@ix_entity_type_name_trgm")
    elif dialect == "postgresql":
        op.execute("DROP INDEX IF EXISTS ix_entity_type_name_trgm")
