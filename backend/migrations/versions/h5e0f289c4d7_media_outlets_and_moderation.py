"""Add media_outlet registry table and media_leaning / media_reliability columns on entity.

Revision ID: h5e0f289c4d7
Revises: g4d9e178b3c6
Create Date: 2026-12-28 21:35:00.000000
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "h5e0f289c4d7"
down_revision: str | Sequence[str] | None = "g4d9e178b3c6"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Create media_outlet table and denormalized media rating columns on entity."""
    op.create_table(
        "media_outlet",
        sa.Column("domain", sa.String(length=160), nullable=False),
        sa.Column("name", sa.String(), nullable=False),
        sa.Column("aliases_csv", sa.String(), nullable=True),
        sa.Column("country_code", sa.String(length=8), nullable=True),
        sa.Column(
            "political_leaning",
            sa.String(),
            nullable=False,
            server_default="unknown",
        ),
        sa.Column("leaning_score", sa.Float(), nullable=False, server_default="0.0"),
        sa.Column(
            "reliability_tier",
            sa.String(),
            nullable=False,
            server_default="unrated",
        ),
        sa.Column(
            "reliability_score", sa.Float(), nullable=False, server_default="0.5"
        ),
        sa.Column(
            "is_state_media", sa.Boolean(), nullable=False, server_default=sa.false()
        ),
        sa.Column(
            "human_verified", sa.Boolean(), nullable=False, server_default=sa.false()
        ),
        sa.Column("notes", sa.String(), nullable=True),
        sa.Column("updated_at", sa.DateTime(), nullable=False),
        sa.PrimaryKeyConstraint("domain"),
    )
    op.create_index(
        "ix_media_outlet_leaning",
        "media_outlet",
        ["political_leaning"],
        unique=False,
    )
    op.create_index(
        "ix_media_outlet_reliability",
        "media_outlet",
        ["reliability_tier"],
        unique=False,
    )

    op.add_column("entity", sa.Column("media_leaning", sa.String(), nullable=True))
    op.add_column("entity", sa.Column("media_reliability", sa.Float(), nullable=True))
    op.create_index(
        "ix_entity_media_leaning",
        "entity",
        ["type", "media_leaning"],
        unique=False,
    )


def downgrade() -> None:
    """Drop media_outlet table and entity media rating columns."""
    op.drop_index("ix_entity_media_leaning", table_name="entity")
    op.drop_column("entity", "media_reliability")
    op.drop_column("entity", "media_leaning")
    op.drop_index("ix_media_outlet_reliability", table_name="media_outlet")
    op.drop_index("ix_media_outlet_leaning", table_name="media_outlet")
    op.drop_table("media_outlet")
