"""Add authentication, RBAC role, token_version, and lockout columns to user table.

Revision ID: j7a2b401e6f9
Revises: i6f1a390d5e8
Create Date: 2026-12-28 22:45:00.000000
"""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "j7a2b401e6f9"
down_revision: str | Sequence[str] | None = "i6f1a390d5e8"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    """Extend `user` table with scrypt password hash, RBAC role, token revocation, and lockout."""
    op.add_column(
        "user",
        sa.Column(
            "password_hash",
            sa.String(length=256),
            nullable=False,
            server_default="",
        ),
    )
    op.add_column(
        "user",
        sa.Column("role", sa.String(), nullable=False, server_default="user"),
    )
    op.add_column(
        "user",
        sa.Column("is_active", sa.Boolean(), nullable=False, server_default=sa.true()),
    )
    op.add_column(
        "user",
        sa.Column("token_version", sa.Integer(), nullable=False, server_default="1"),
    )
    op.add_column(
        "user",
        sa.Column(
            "failed_login_attempts",
            sa.Integer(),
            nullable=False,
            server_default="0",
        ),
    )
    op.add_column("user", sa.Column("locked_until", sa.DateTime(), nullable=True))
    op.add_column(
        "user",
        sa.Column(
            "created_at",
            sa.DateTime(),
            nullable=False,
            server_default=sa.text("CURRENT_TIMESTAMP"),
        ),
    )
    op.add_column("user", sa.Column("last_login_at", sa.DateTime(), nullable=True))
    op.create_index("ix_user_role", "user", ["role"], unique=False)


def downgrade() -> None:
    """Revert user authentication & RBAC columns."""
    op.drop_index("ix_user_role", table_name="user")
    op.drop_column("user", "last_login_at")
    op.drop_column("user", "created_at")
    op.drop_column("user", "locked_until")
    op.drop_column("user", "failed_login_attempts")
    op.drop_column("user", "token_version")
    op.drop_column("user", "is_active")
    op.drop_column("user", "role")
    op.drop_column("user", "password_hash")
