"""add published_at and source_updated_at columns to entity and source_reference

Revision ID: f3c8d067a2b5
Revises: e2b7c956f1a4
Create Date: 2026-12-28 20:30:00.000000

"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision: str = "f3c8d067a2b5"
down_revision: str | Sequence[str] | None = "e2b7c956f1a4"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Add article/source creation (published_at) and post-ingestion update timestamps."""
    op.add_column("entity", sa.Column("published_at", sa.DateTime(), nullable=True))
    op.add_column(
        "entity", sa.Column("source_updated_at", sa.DateTime(), nullable=True)
    )
    op.create_index("ix_entity_published_at", "entity", ["published_at"], unique=False)

    op.add_column(
        "source_reference", sa.Column("published_at", sa.DateTime(), nullable=True)
    )
    op.add_column(
        "source_reference",
        sa.Column("source_updated_at", sa.DateTime(), nullable=True),
    )


def downgrade() -> None:
    """Drop published_at and source_updated_at columns."""
    op.drop_column("source_reference", "source_updated_at")
    op.drop_column("source_reference", "published_at")
    op.drop_index("ix_entity_published_at", table_name="entity")
    op.drop_column("entity", "source_updated_at")
    op.drop_column("entity", "published_at")
