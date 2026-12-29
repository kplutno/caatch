"""Add editorial_feedback table for admin and moderator human feedback.

Revision ID: r5c0d289g4b7
Revises: q4b9c178f3a6
Create Date: 2026-12-29 13:45:00.000000
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "r5c0d289g4b7"
down_revision: str | Sequence[str] | None = "q4b9c178f3a6"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    if "editorial_feedback" not in set(inspector.get_table_names()):
        op.create_table(
            "editorial_feedback",
            sa.Column("id", sa.Uuid(), nullable=False),
            sa.Column(
                "category", sa.String(), nullable=False, server_default="data_quality"
            ),
            sa.Column("target_name", sa.String(length=200), nullable=True),
            sa.Column("target_entity_id", sa.Uuid(), nullable=True),
            sa.Column("message", sa.String(length=2000), nullable=False),
            sa.Column("status", sa.String(), nullable=False, server_default="open"),
            sa.Column("author_id", sa.Integer(), nullable=True),
            sa.Column("author_email", sa.String(length=200), nullable=False),
            sa.Column("author_role", sa.String(length=32), nullable=False),
            sa.Column("created_at", sa.DateTime(), nullable=False),
            sa.Column("resolved_at", sa.DateTime(), nullable=True),
            sa.Column("resolved_by_email", sa.String(length=200), nullable=True),
            sa.PrimaryKeyConstraint("id"),
        )
        op.create_index(
            "ix_editorial_feedback_status_created",
            "editorial_feedback",
            ["status", "created_at"],
            unique=False,
        )
        op.create_index(
            "ix_editorial_feedback_category",
            "editorial_feedback",
            ["category"],
            unique=False,
        )


def downgrade() -> None:
    bind = op.get_bind()
    inspector = sa.inspect(bind)
    if "editorial_feedback" in set(inspector.get_table_names()):
        op.drop_index("ix_editorial_feedback_category", table_name="editorial_feedback")
        op.drop_index(
            "ix_editorial_feedback_status_created", table_name="editorial_feedback"
        )
        op.drop_table("editorial_feedback")
