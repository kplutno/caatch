"""add structured geographic fields to entity

Revision ID: b8e4f923c6d1
Revises: a7d3e812f4c9
Create Date: 2026-12-28 19:20:00.000000

"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

# revision identifiers, used by Alembic.
revision: str = "b8e4f923c6d1"
down_revision: str | Sequence[str] | None = "a7d3e812f4c9"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Add nullable country/region/city/coordinate/place_kind columns and composite index."""
    op.add_column(
        "entity", sa.Column("country_code", sa.String(length=8), nullable=True)
    )
    op.add_column("entity", sa.Column("country_name", sa.String(), nullable=True))
    op.add_column("entity", sa.Column("region", sa.String(), nullable=True))
    op.add_column("entity", sa.Column("city", sa.String(), nullable=True))
    op.add_column("entity", sa.Column("latitude", sa.Float(), nullable=True))
    op.add_column("entity", sa.Column("longitude", sa.Float(), nullable=True))
    op.add_column("entity", sa.Column("place_kind", sa.String(), nullable=True))
    op.create_index(
        "ix_entity_type_country_city",
        "entity",
        ["type", "country_code", "city", "relevance_score", "id"],
        unique=False,
    )


def downgrade() -> None:
    """Drop geographic columns and index from entity."""
    op.drop_index("ix_entity_type_country_city", table_name="entity")
    op.drop_column("entity", "place_kind")
    op.drop_column("entity", "longitude")
    op.drop_column("entity", "latitude")
    op.drop_column("entity", "city")
    op.drop_column("entity", "region")
    op.drop_column("entity", "country_name")
    op.drop_column("entity", "country_code")
