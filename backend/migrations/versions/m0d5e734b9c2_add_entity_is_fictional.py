"""Add is_fictional boolean flag to entity for marking fictional characters (e.g. Harry Potter).

Revision ID: m0d5e734b9c2
Revises: l9c4d623a8b1
Create Date: 2026-12-29 10:25:00.000000
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "m0d5e734b9c2"
down_revision: str | Sequence[str] | None = "l9c4d623a8b1"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Add non-null is_fictional boolean flag (default false) to entity."""
    op.add_column(
        "entity",
        sa.Column(
            "is_fictional",
            sa.Boolean(),
            nullable=False,
            server_default=sa.false(),
        ),
    )


def downgrade() -> None:
    """Remove is_fictional column from entity."""
    op.drop_column("entity", "is_fictional")
