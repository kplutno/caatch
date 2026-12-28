"""Admin-only user directory and role/status management endpoints."""

from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Request, status
from sqlalchemy.exc import IntegrityError
from sqlmodel import col, func, select
from sqlmodel.ext.asyncio.session import AsyncSession

from app.database import get_session
from app.models.user import (
    AdminUserUpdateRequest,
    User,
    UserCreate,
    UserRead,
    UserRole,
)
from app.observability import log_security_event
from app.services.security import (
    hash_password,
    normalize_email,
    require_admin,
    validate_password_strength,
)

router = APIRouter(prefix="/api/users", tags=["users"])


@router.post("", response_model=UserRead)
async def create_user(
    user_in: UserCreate,
    session: Annotated[AsyncSession, Depends(get_session)],
    _admin: Annotated[User | None, Depends(require_admin)],
):
    """Admin-only user creation with explicit role assignment."""
    validate_password_strength(user_in.password)
    db_user = User(
        name=user_in.name.strip(),
        email=normalize_email(str(user_in.email)),
        password_hash=hash_password(user_in.password),
        role=user_in.role,
        is_active=True,
        token_version=1,
    )
    session.add(db_user)
    try:
        await session.commit()
        await session.refresh(db_user)
        return db_user
    except IntegrityError as err:
        await session.rollback()
        raise HTTPException(status_code=400, detail="Email already exists") from err


@router.get("", response_model=list[UserRead])
async def read_users(
    session: Annotated[AsyncSession, Depends(get_session)],
    _admin: Annotated[User | None, Depends(require_admin)],
):
    """Admin-only listing of registered users (never returns password hashes)."""
    users = await session.exec(select(User).order_by(col(User.id).asc()))
    return list(users.all())


@router.patch("/{user_id}", response_model=UserRead)
async def update_user_role_or_status(
    user_id: int,
    payload: AdminUserUpdateRequest,
    request: Request,
    session: Annotated[AsyncSession, Depends(get_session)],
    actor: Annotated[User | None, Depends(require_admin)],
):
    """Admin-only role/status update with last-admin safeguard and instant token revocation."""
    target = await session.get(User, user_id)
    if target is None:
        raise HTTPException(status_code=404, detail="User not found")

    # Prevent demoting or deactivating the last active admin
    target_is_admin = (
        str(getattr(target.role, "value", target.role)) == UserRole.ADMIN.value
    )
    removing_admin = (payload.role is not None and payload.role != UserRole.ADMIN) or (
        payload.is_active is False
    )
    if target_is_admin and removing_admin:
        active_admins = int(
            (
                await session.exec(
                    select(func.count())
                    .select_from(User)
                    .where(
                        (col(User.role) == UserRole.ADMIN.value)
                        & (col(User.is_active) == True)
                    )
                )
            ).one()
        )
        if active_admins <= 1:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail="Cannot remove or deactivate the last active administrator.",
            )

    if payload.role is not None:
        target.role = payload.role
    if payload.is_active is not None:
        target.is_active = payload.is_active
    target.token_version = int(target.token_version) + 1

    session.add(target)
    await session.commit()
    await session.refresh(target)

    log_security_event(
        "user_role_or_status_changed",
        outcome="success",
        user_email=str(actor.email) if actor else "internal",
        user_role="admin",
        client_ip=request.client.host if request.client else "unknown",
        details={
            "target_email": str(target.email),
            "new_role": str(getattr(target.role, "value", target.role)),
            "is_active": target.is_active,
        },
    )
    return target
