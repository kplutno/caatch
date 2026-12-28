"""add ended_at column to entity

Revision ID: 9c2a1d74e5b1
Revises: 8b4e2f91c3a0
Create Date: 2026-12-28 18:58:00.000000

"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision: str = "9c2a1d74e5b1"
down_revision: str | Sequence[str] | None = "8b4e2f91c3a0"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Add nullable ended_at timestamp to unified entity table."""
    op.add_column("entity", sa.Column("ended_at", sa.DateTime(), nullable=True))


def downgrade() -> None:
    """Remove ended_at timestamp from unified entity table."""
    op.drop_column("entity", "ended_at")
