"""add url and publisher columns to entity for publication support

Revision ID: e2b7c956f1a4
Revises: d1a6b845e9f3
Create Date: 2026-12-28 20:20:00.000000

"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision: str = "e2b7c956f1a4"
down_revision: str | Sequence[str] | None = "d1a6b845e9f3"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Add nullable url and publisher columns plus index to entity."""
    op.add_column("entity", sa.Column("url", sa.String(), nullable=True))
    op.add_column("entity", sa.Column("publisher", sa.String(), nullable=True))
    op.create_index("ix_entity_url", "entity", ["url"], unique=False)


def downgrade() -> None:
    """Drop url and publisher columns from entity."""
    op.drop_index("ix_entity_url", table_name="entity")
    op.drop_column("entity", "publisher")
    op.drop_column("entity", "url")
