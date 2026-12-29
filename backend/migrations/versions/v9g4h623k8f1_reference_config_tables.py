"""Add editable DB-backed reference configuration tables (`geo_scope`, `weight_policy`).

Revision ID: v9g4h623k8f1
Revises: u8f3g512j7e0
Create Date: 2026-12-29 17:00:00.000000
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "v9g4h623k8f1"
down_revision: str | Sequence[str] | None = "u8f3g512j7e0"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "geo_scope",
        sa.Column("scope_key", sa.String(length=32), nullable=False),
        sa.Column("label", sa.String(length=80), nullable=False),
        sa.Column("country_codes_csv", sa.Text(), nullable=False, server_default=""),
        sa.Column(
            "human_verified", sa.Boolean(), nullable=False, server_default=sa.false()
        ),
        sa.Column("updated_at", sa.DateTime(), nullable=False),
        sa.PrimaryKeyConstraint("scope_key"),
    )
    op.create_table(
        "weight_policy",
        sa.Column("policy_key", sa.String(length=64), nullable=False),
        sa.Column("source_type", sa.String(length=24), nullable=False),
        sa.Column("label", sa.String(length=32), nullable=False),
        sa.Column("target_type", sa.String(length=24), nullable=False),
        sa.Column("base_weight", sa.Float(), nullable=False, server_default="1.0"),
        sa.Column(
            "decay_scale_hours", sa.Float(), nullable=False, server_default="720.0"
        ),
        sa.Column("secondary_scale_hours", sa.Float(), nullable=True),
        sa.Column("fast_weight", sa.Float(), nullable=False, server_default="1.0"),
        sa.Column("decay_shift", sa.Float(), nullable=False, server_default="2.0"),
        sa.Column("min_freshness", sa.Float(), nullable=False, server_default="0.05"),
        sa.Column(
            "unknown_freshness", sa.Float(), nullable=False, server_default="0.10"
        ),
        sa.Column("ongoing_freshness", sa.Float(), nullable=True),
        sa.Column(
            "human_verified", sa.Boolean(), nullable=False, server_default=sa.false()
        ),
        sa.Column("updated_at", sa.DateTime(), nullable=False),
        sa.PrimaryKeyConstraint("policy_key"),
    )


def downgrade() -> None:
    op.drop_table("weight_policy")
    op.drop_table("geo_scope")
