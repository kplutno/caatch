"""Add is_journalist boolean flag to entity for tracking journalists separately from public figures.

Revision ID: o2f7a956d1e4
Revises: n1e6f845c0d3
Create Date: 2026-12-29 12:02:00.000000
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "o2f7a956d1e4"
down_revision: str | Sequence[str] | None = "n1e6f845c0d3"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Add non-null is_journalist boolean flag (default false) to entity."""
    op.add_column(
        "entity",
        sa.Column(
            "is_journalist",
            sa.Boolean(),
            nullable=False,
            server_default=sa.false(),
        ),
    )


def downgrade() -> None:
    """Remove is_journalist column from entity."""
    op.drop_column("entity", "is_journalist")
