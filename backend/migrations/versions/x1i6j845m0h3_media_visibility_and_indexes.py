"""Add explicit `media_outlet.is_visible` column and composite visibility ranking index.

Revision ID: x1i6j845m0h3
Revises: w0h5i734l9g2
Create Date: 2026-12-29 17:30:00.000000
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "x1i6j845m0h3"
down_revision: str | Sequence[str] | None = "w0h5i734l9g2"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    dialect = op.get_bind().dialect.name
    with op.get_context().autocommit_block():
        if dialect == "sqlite":
            op.add_column(
                "media_outlet",
                sa.Column(
                    "is_visible",
                    sa.Boolean(),
                    nullable=False,
                    server_default=sa.false(),
                ),
            )
        else:
            op.execute(
                "ALTER TABLE media_outlet ADD COLUMN IF NOT EXISTS "
                "is_visible BOOLEAN NOT NULL DEFAULT false"
            )
        op.execute(
            """
            UPDATE media_outlet
            SET is_visible = CASE
                WHEN is_filtered_out = true OR reliability_tier = 'unrated' THEN false
                ELSE true
            END
            """
        )
        op.execute("UPDATE media_outlet SET is_filtered_out = NOT is_visible")
        if dialect == "sqlite":
            op.create_index(
                "ix_media_outlet_visible_rank",
                "media_outlet",
                ["is_visible", "publication_count", "reliability_score", "domain"],
            )
        else:
            op.execute(
                "CREATE INDEX IF NOT EXISTS ix_media_outlet_visible_rank "
                "ON media_outlet (is_visible, publication_count DESC, reliability_score DESC, domain)"
            )


def downgrade() -> None:
    with op.get_context().autocommit_block():
        op.drop_index("ix_media_outlet_visible_rank", table_name="media_outlet")
        op.drop_column("media_outlet", "is_visible")
