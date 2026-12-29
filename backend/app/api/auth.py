"""Authentication, session management, profile, and password-change endpoints."""

from typing import Annotated, Any

from fastapi import APIRouter, Depends, HTTPException, Request, Response, status
from sqlalchemy.exc import IntegrityError
from sqlmodel import col, select
from sqlmodel.ext.asyncio.session import AsyncSession

from app.database import get_session
from app.models.user import (
    LoginRequest,
    PasswordChangeRequest,
    ProfileUpdateRequest,
    RegisterRequest,
    User,
    UserRead,
    UserRole,
)
from app.observability import log_security_event
from app.services.security import (
    CSRF_COOKIE_NAME,
    check_rate_limit,
    clear_auth_cookies,
    create_access_token,
    get_optional_current_user,
    hash_password_async,
    is_account_locked,
    normalize_email,
    record_failed_login,
    record_successful_login,
    require_current_user,
    set_auth_cookies,
    user_role_name,
    validate_password_strength,
    verify_password_async,
    verify_timing_consistent_fallback_async,
)

router = APIRouter(prefix="/api/auth", tags=["auth"])


@router.post("/register", status_code=status.HTTP_201_CREATED)
async def register_user(
    payload: RegisterRequest,
    request: Request,
    response: Response,
    session: Annotated[AsyncSession, Depends(get_session)],
) -> dict[str, Any]:
    """Create a standard member account (role is always forced to `user`)."""
    check_rate_limit(request, action="register", max_requests=10, window_seconds=300)
    clean_name = payload.name.strip()
    if not clean_name:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Display name cannot be empty.",
        )
    validate_password_strength(payload.password)

    email = normalize_email(str(payload.email))
    user = User(
        name=clean_name,
        email=email,
        password_hash=await hash_password_async(payload.password),
        role=UserRole.USER,
        is_active=True,
        token_version=1,
    )
    session.add(user)
    try:
        await session.commit()
        await session.refresh(user)
    except IntegrityError as err:
        await session.rollback()
        raise HTTPException(
            status_code=status.HTTP_409_CONFLICT,
            detail="An account with this email already exists.",
        ) from err

    token = create_access_token(user)
    csrf_token = set_auth_cookies(response, token)
    log_security_event(
        "user_registered",
        outcome="success",
        user_email=email,
        user_role=UserRole.USER.value,
        client_ip=request.client.host if request.client else "unknown",
    )
    return {
        "user": UserRead.model_validate(user).model_dump(),
        "access_token": token,
        "token_type": "bearer",
        "csrf_token": csrf_token,
    }


@router.post("/login")
async def login_user(
    payload: LoginRequest,
    request: Request,
    response: Response,
    session: Annotated[AsyncSession, Depends(get_session)],
) -> dict[str, Any]:
    """Authenticate a user with rate limiting, lockout protection, and HttpOnly cookies."""
    check_rate_limit(request, action="login", max_requests=15, window_seconds=300)
    email = normalize_email(str(payload.email))
    client_ip = request.client.host if request.client else "unknown"

    user = (await session.exec(select(User).where(col(User.email) == email))).first()
    if user is None:
        await verify_timing_consistent_fallback_async(payload.password)
        log_security_event(
            "login_failed",
            outcome="failure",
            user_email=email,
            client_ip=client_ip,
            details={"reason": "unknown_email"},
        )
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid email or password.",
        )

    if not user.is_active:
        await verify_timing_consistent_fallback_async(payload.password)
        log_security_event(
            "login_failed",
            outcome="failure",
            user_email=email,
            client_ip=client_ip,
            details={"reason": "inactive_account"},
        )
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="This account has been deactivated.",
        )

    if is_account_locked(user):
        log_security_event(
            "login_blocked_locked",
            outcome="failure",
            user_email=email,
            client_ip=client_ip,
        )
        raise HTTPException(
            status_code=status.HTTP_423_LOCKED,
            detail="Account temporarily locked due to too many failed attempts. Please try again in 15 minutes.",
        )

    if not await verify_password_async(payload.password, user.password_hash):
        record_failed_login(user)
        session.add(user)
        await session.commit()
        log_security_event(
            "login_failed",
            outcome="failure",
            user_email=email,
            client_ip=client_ip,
            details={
                "reason": "bad_password",
                "failed_attempts": user.failed_login_attempts,
                "locked": user.locked_until is not None,
            },
        )
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid email or password.",
        )

    record_successful_login(user)
    session.add(user)
    await session.commit()
    await session.refresh(user)

    token = create_access_token(user)
    csrf_token = set_auth_cookies(response, token)
    role_val = user_role_name(user)
    log_security_event(
        "login_succeeded",
        outcome="success",
        user_email=email,
        user_role=role_val,
        client_ip=client_ip,
    )
    return {
        "user": UserRead.model_validate(user).model_dump(),
        "access_token": token,
        "token_type": "bearer",
        "csrf_token": csrf_token,
    }


@router.post("/logout")
async def logout_user(
    request: Request,
    response: Response,
    session: Annotated[AsyncSession, Depends(get_session)],
    user: Annotated[User | None, Depends(get_optional_current_user)],
) -> dict[str, str]:
    """Revoke active tokens server-side (via token_version bump) and clear cookies."""
    if user is not None:
        user.token_version = int(user.token_version) + 1
        session.add(user)
        await session.commit()
        log_security_event(
            "logout",
            outcome="success",
            user_email=str(user.email),
            user_role=user_role_name(user),
            client_ip=request.client.host if request.client else "unknown",
        )
    clear_auth_cookies(response)
    return {"status": "signed_out"}


@router.get("/me")
async def get_me(
    request: Request,
    user: Annotated[User | None, Depends(get_optional_current_user)],
) -> dict[str, Any]:
    """Return current signed-in user or `null` (safe for UI hydration)."""
    if user is None:
        return {"user": None, "csrf_token": None}
    return {
        "user": UserRead.model_validate(user).model_dump(),
        "csrf_token": request.cookies.get(CSRF_COOKIE_NAME),
    }


@router.patch("/me")
async def update_my_profile(
    payload: ProfileUpdateRequest,
    user: Annotated[User, Depends(require_current_user)],
    session: Annotated[AsyncSession, Depends(get_session)],
) -> dict[str, Any]:
    """Update the authenticated user's own display name."""
    clean_name = payload.name.strip()
    if not clean_name:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Display name cannot be empty.",
        )
    user.name = clean_name
    session.add(user)
    await session.commit()
    await session.refresh(user)
    return {"user": UserRead.model_validate(user).model_dump()}


@router.post("/change-password")
async def change_my_password(
    payload: PasswordChangeRequest,
    request: Request,
    response: Response,
    user: Annotated[User, Depends(require_current_user)],
    session: Annotated[AsyncSession, Depends(get_session)],
) -> dict[str, Any]:
    """Change password, invalidate all existing sessions, and issue a fresh token."""
    check_rate_limit(
        request,
        action="change_password",
        max_requests=10,
        window_seconds=900,
        subject=f"user:{user.id}",
    )
    if not await verify_password_async(payload.current_password, user.password_hash):
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Current password is incorrect.",
        )
    validate_password_strength(payload.new_password)
    user.password_hash = await hash_password_async(payload.new_password)
    user.token_version = int(user.token_version) + 1
    session.add(user)
    await session.commit()
    await session.refresh(user)

    token = create_access_token(user)
    csrf_token = set_auth_cookies(response, token)
    log_security_event(
        "password_changed",
        outcome="success",
        user_email=str(user.email),
        user_role=str(getattr(user.role, "value", user.role)),
        client_ip=request.client.host if request.client else "unknown",
    )
    return {
        "status": "password_updated",
        "access_token": token,
        "csrf_token": csrf_token,
    }
