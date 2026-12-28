"""Thorough security, authentication, RBAC, CSRF, lockout, rate-limit, and source-reliability tests."""

from datetime import UTC, datetime, timedelta

import pytest
from httpx import AsyncClient
from sqlmodel.ext.asyncio.session import AsyncSession

from app.models.connection import Connection, ConnectionLabel
from app.models.entity import Entity, EntityType
from app.models.user import User, UserRole
from app.services.freshness import evaluate_connection_freshness
from app.services.security import (
    ACCESS_COOKIE_NAME,
    CSRF_COOKIE_NAME,
    CSRF_HEADER_NAME,
    create_access_token,
    hash_password,
    reset_rate_limits,
)

pytestmark = pytest.mark.asyncio


async def test_source_reliability_scales_both_freshness_and_weight() -> None:
    """Lower-reliability media sources must yield lower freshness AND lower weight."""
    now = datetime.now(UTC).replace(tzinfo=None)
    person = Entity(type=EntityType.person, name="Donald Tusk")
    event = Entity(
        type=EntityType.event,
        name="EU Summit",
        occurred_at=now - timedelta(hours=4),
    )
    conn = Connection(
        source_id=person.id,
        target_id=event.id,
        label=ConnectionLabel.ATTENDED,
    )

    high_score = evaluate_connection_freshness(
        person, conn, event, now=now, source_count=2, avg_reliability=0.95
    )
    low_score = evaluate_connection_freshness(
        person, conn, event, now=now, source_count=2, avg_reliability=0.35
    )
    assert high_score.freshness > low_score.freshness
    assert high_score.weight > low_score.weight * 1.8


async def test_registration_privilege_escalation_blocked_and_password_policy(
    anon_client: AsyncClient,
) -> None:
    # Weak password rejected
    weak = await anon_client.post(
        "/api/auth/register",
        json={"name": "Weak", "email": "weak@example.com", "password": "short"},
    )
    assert weak.status_code == 422

    no_digit = await anon_client.post(
        "/api/auth/register",
        json={
            "name": "NoDigit",
            "email": "nodigit@example.com",
            "password": "AllLettersOnly",
        },
    )
    assert no_digit.status_code == 400

    # Attempt privilege escalation by sending role='admin' -> MUST be forced to 'user'
    reg = await anon_client.post(
        "/api/auth/register",
        json={
            "name": "Regular Member",
            "email": "Member@Example.com",
            "password": "ValidPassword123",
            "role": "admin",
        },
    )
    assert reg.status_code == 201
    data = reg.json()
    assert data["user"]["email"] == "member@example.com"
    assert data["user"]["role"] == "user"
    assert "password_hash" not in data["user"]

    # OWASP Security headers present
    assert reg.headers.get("x-content-type-options") == "nosniff"
    assert reg.headers.get("x-frame-options") == "DENY"
    assert "no-store" in (reg.headers.get("cache-control") or "")

    # HttpOnly cookie set on auth response
    set_cookies = reg.headers.get_list("set-cookie")
    access_cookie_hdr = [
        c for c in set_cookies if c.startswith(f"{ACCESS_COOKIE_NAME}=")
    ]
    assert len(access_cookie_hdr) == 1
    assert "httponly" in access_cookie_hdr[0].lower()
    assert "samesite=lax" in access_cookie_hdr[0].lower()


async def test_rbac_matrix_for_anon_user_moderator_and_admin(
    anon_client: AsyncClient,
    db_session: AsyncSession,
) -> None:
    # Seed 1 user, 1 moderator, 1 admin
    u_member = User(
        name="Member",
        email="member@example.com",
        password_hash=hash_password("MemberPass123"),
        role=UserRole.USER,
    )
    u_mod = User(
        name="Moderator",
        email="mod@example.com",
        password_hash=hash_password("ModeratorPass123"),
        role=UserRole.MODERATOR,
    )
    u_admin = User(
        name="Admin",
        email="admin@example.com",
        password_hash=hash_password("AdminPass123"),
        role=UserRole.ADMIN,
    )
    for u in (u_member, u_mod, u_admin):
        db_session.add(u)
    await db_session.commit()
    for u in (u_member, u_mod, u_admin):
        await db_session.refresh(u)

    # 1. Anonymous user -> 401 on admin, system pipelines, and user directory
    assert (await anon_client.get("/api/admin/overview")).status_code == 401
    assert (await anon_client.get("/api/admin/hitl-queue")).status_code == 401
    assert (await anon_client.post("/api/system/quality-check")).status_code == 401
    assert (await anon_client.get("/api/users")).status_code == 401

    # 2. Regular member -> 403 on all admin/moderator/system endpoints
    member_hdr = {"Authorization": f"Bearer {create_access_token(u_member)}"}
    assert (
        await anon_client.get("/api/admin/overview", headers=member_hdr)
    ).status_code == 403
    assert (
        await anon_client.get("/api/admin/hitl-queue", headers=member_hdr)
    ).status_code == 403
    assert (
        await anon_client.post("/api/system/quality-check", headers=member_hdr)
    ).status_code == 403
    assert (await anon_client.get("/api/users", headers=member_hdr)).status_code == 403

    # 3. Moderator -> 200 on Data Quality & HITL queues, 403 on Admin-only user mgmt & pipelines
    mod_hdr = {"Authorization": f"Bearer {create_access_token(u_mod)}"}
    assert (
        await anon_client.get("/api/admin/overview", headers=mod_hdr)
    ).status_code == 200
    assert (
        await anon_client.get("/api/admin/hitl-queue", headers=mod_hdr)
    ).status_code == 200
    assert (
        await anon_client.post("/api/system/quality-check", headers=mod_hdr)
    ).status_code == 403
    assert (await anon_client.get("/api/users", headers=mod_hdr)).status_code == 403

    # 4. Admin -> 200 on all admin, pipeline, and user management endpoints
    admin_hdr = {"Authorization": f"Bearer {create_access_token(u_admin)}"}
    assert (
        await anon_client.get("/api/admin/overview", headers=admin_hdr)
    ).status_code == 200
    assert (
        await anon_client.post("/api/system/quality-check", headers=admin_hdr)
    ).status_code == 200
    users_resp = await anon_client.get("/api/users", headers=admin_hdr)
    assert users_resp.status_code == 200
    assert len(users_resp.json()) == 3

    # Last-admin protection: cannot demote the sole active admin
    demote_self = await anon_client.patch(
        f"/api/users/{u_admin.id}",
        json={"role": "user"},
        headers=admin_hdr,
    )
    assert demote_self.status_code == 400

    # Admin can promote member -> moderator, immediately revoking member's old token
    promote = await anon_client.patch(
        f"/api/users/{u_member.id}",
        json={"role": "moderator"},
        headers=admin_hdr,
    )
    assert promote.status_code == 200
    assert promote.json()["role"] == "moderator"
    # Member's old token (token_version=1) is now revoked
    me_after = await anon_client.get("/api/auth/me", headers=member_hdr)
    assert me_after.json()["user"] is None


async def test_csrf_protection_token_revocation_tampered_jwt_and_lockout(
    anon_client: AsyncClient,
    db_session: AsyncSession,
) -> None:
    # Register user (sets access + csrf cookies on anon_client)
    reg = await anon_client.post(
        "/api/auth/register",
        json={
            "name": "Alice Security",
            "email": "alice@example.com",
            "password": "AlicePassword123",
        },
    )
    assert reg.status_code == 201
    csrf_tok = reg.json()["csrf_token"]
    old_bearer = reg.json()["access_token"]

    # Cookie-authenticated mutating request WITHOUT X-CSRF-Token -> 403
    no_csrf = await anon_client.patch("/api/auth/me", json={"name": "Hacked"})
    assert no_csrf.status_code == 403

    # With valid X-CSRF-Token -> 200
    with_csrf = await anon_client.patch(
        "/api/auth/me",
        json={"name": "Alice Verified"},
        headers={CSRF_HEADER_NAME: csrf_tok},
    )
    assert with_csrf.status_code == 200
    assert with_csrf.json()["user"]["name"] == "Alice Verified"

    # Change password revokes old bearer token immediately
    chg = await anon_client.post(
        "/api/auth/change-password",
        json={
            "current_password": "AlicePassword123",
            "new_password": "NewStrongPassword456",
        },
        headers={CSRF_HEADER_NAME: csrf_tok},
    )
    assert chg.status_code == 200
    new_bearer = chg.json()["access_token"]
    new_csrf = chg.json()["csrf_token"]

    # Clear cookies and verify old bearer is rejected while new bearer succeeds
    anon_client.cookies.clear()
    assert (
        await anon_client.get(
            "/api/auth/me", headers={"Authorization": f"Bearer {old_bearer}"}
        )
    ).json()["user"] is None
    assert (
        await anon_client.get(
            "/api/auth/me", headers={"Authorization": f"Bearer {new_bearer}"}
        )
    ).json()["user"]["email"] == "alice@example.com"

    # Tampered JWT is rejected
    tampered = new_bearer[:-4] + "AAAA"
    assert (
        await anon_client.get(
            "/api/auth/me", headers={"Authorization": f"Bearer {tampered}"}
        )
    ).json()["user"] is None

    # Logout with Bearer token revokes new_bearer too
    logout = await anon_client.post(
        "/api/auth/logout", headers={"Authorization": f"Bearer {new_bearer}"}
    )
    assert logout.status_code == 200
    assert (
        await anon_client.get(
            "/api/auth/me", headers={"Authorization": f"Bearer {new_bearer}"}
        )
    ).json()["user"] is None
    assert new_csrf  # non-empty

    # 5 failed logins trigger 423 account lockout
    reset_rate_limits()
    for _ in range(5):
        r = await anon_client.post(
            "/api/auth/login",
            json={"email": "alice@example.com", "password": "WrongPassword999"},
        )
        assert r.status_code == 401
    locked = await anon_client.post(
        "/api/auth/login",
        json={"email": "alice@example.com", "password": "NewStrongPassword456"},
    )
    assert locked.status_code == 423


async def test_login_rate_limiting_returns_429(anon_client: AsyncClient) -> None:
    reset_rate_limits()
    for _ in range(15):
        r = await anon_client.post(
            "/api/auth/login",
            json={"email": "nobody@example.com", "password": "SomePassword123"},
        )
        assert r.status_code == 401
    blocked = await anon_client.post(
        "/api/auth/login",
        json={"email": "nobody@example.com", "password": "SomePassword123"},
    )
    assert blocked.status_code == 429
    assert "retry-after" in blocked.headers
    assert CSRF_COOKIE_NAME  # imported sanity
