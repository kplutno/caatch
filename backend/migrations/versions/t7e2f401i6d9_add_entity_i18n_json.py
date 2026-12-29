"""Add nullable entity.i18n_json column for multi-language localized Storyline titles/descriptions.

Revision ID: t7e2f401i6d9
Revises: s6d1e390h5c8
Create Date: 2026-12-29 16:12:00.000000
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "t7e2f401i6d9"
down_revision: str | Sequence[str] | None = "s6d1e390h5c8"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    if "entity" in set(inspector.get_table_names()):
        cols = {c["name"] for c in inspector.get_columns("entity")}
        if "i18n_json" not in cols:
            op.add_column("entity", sa.Column("i18n_json", sa.Text(), nullable=True))


def downgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    if "entity" in set(inspector.get_table_names()):
        cols = {c["name"] for c in inspector.get_columns("entity")}
        if "i18n_json" in cols:
            op.drop_column("entity", "i18n_json")
