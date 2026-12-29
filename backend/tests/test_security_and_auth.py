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

    # 1. Anonymous user -> 401 on admin, read-only pipeline telemetry, and user directory
    assert (await anon_client.get("/api/admin/overview")).status_code == 401
    assert (await anon_client.get("/api/admin/hitl-queue")).status_code == 401
    assert (await anon_client.get("/api/system/pipelines/catalog")).status_code == 401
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
        await anon_client.get("/api/system/pipelines/catalog", headers=member_hdr)
    ).status_code == 403
    assert (await anon_client.get("/api/users", headers=member_hdr)).status_code == 403

    # 3. Moderator -> 200 on Data Quality, HITL queues & read-only pipeline status, 403 on user mgmt
    mod_hdr = {"Authorization": f"Bearer {create_access_token(u_mod)}"}
    assert (
        await anon_client.get("/api/admin/overview", headers=mod_hdr)
    ).status_code == 200
    assert (
        await anon_client.get("/api/admin/hitl-queue", headers=mod_hdr)
    ).status_code == 200
    assert (
        await anon_client.get("/api/system/pipelines/catalog", headers=mod_hdr)
    ).status_code == 200
    assert (await anon_client.get("/api/users", headers=mod_hdr)).status_code == 403

    # 4. Admin -> 200 on all admin, pipeline telemetry, and user management endpoints
    admin_hdr = {"Authorization": f"Bearer {create_access_token(u_admin)}"}
    assert (
        await anon_client.get("/api/admin/overview", headers=admin_hdr)
    ).status_code == 200
    assert (
        await anon_client.get("/api/system/pipelines/catalog", headers=admin_hdr)
    ).status_code == 200
    users_resp = await anon_client.get(
        "/api/users?page=1&page_size=2", headers=admin_hdr
    )
    assert users_resp.status_code == 200
    users_payload = users_resp.json()
    assert users_payload["total"] == 3
    assert users_payload["total_pages"] == 2
    assert len(users_payload["items"]) == 2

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


async def test_entity_and_connection_writes_require_moderator_or_admin(
    anon_client: AsyncClient,
    db_session: AsyncSession,
) -> None:
    """All POST/PUT/DELETE mutations on core entities & connections must enforce RBAC."""
    u_member = User(
        name="Member",
        email="member-write@example.com",
        password_hash=hash_password("MemberPass123"),
        role=UserRole.USER,
    )
    u_mod = User(
        name="Moderator",
        email="mod-write@example.com",
        password_hash=hash_password("ModeratorPass123"),
        role=UserRole.MODERATOR,
    )
    db_session.add(u_member)
    db_session.add(u_mod)
    await db_session.commit()
    await db_session.refresh(u_member)
    await db_session.refresh(u_mod)

    member_hdr = {"Authorization": f"Bearer {create_access_token(u_member)}"}
    mod_hdr = {"Authorization": f"Bearer {create_access_token(u_mod)}"}

    # Anonymous visitors -> 401 on every mutating endpoint
    for path in (
        "/api/persons",
        "/api/events",
        "/api/organizations",
        "/api/places",
        "/api/publications",
    ):
        assert (await anon_client.post(path, json={"name": "Anon"})).status_code == 401
        assert (
            await anon_client.post(path, json={"name": "Mem"}, headers=member_hdr)
        ).status_code == 403

    # Moderator can create, update, connect, and delete entities
    p = await anon_client.post(
        "/api/persons", json={"name": "Mod Person"}, headers=mod_hdr
    )
    assert p.status_code == 200
    pid = p.json()["id"]

    pl = await anon_client.post(
        "/api/places", json={"name": "Mod Place"}, headers=mod_hdr
    )
    assert pl.status_code == 200
    plid = pl.json()["id"]

    # Member blocked from updating or deleting existing entity
    assert (
        await anon_client.put(
            f"/api/persons/{pid}", json={"name": "Tampered"}, headers=member_hdr
        )
    ).status_code == 403
    assert (
        await anon_client.delete(f"/api/persons/{pid}", headers=member_hdr)
    ).status_code == 403

    # Connection creation & deletion also strictly gated
    conn_payload = {"source_id": pid, "target_id": plid, "label": "LOCATED_IN"}
    assert (
        await anon_client.post("/api/connections", json=conn_payload)
    ).status_code == 401
    assert (
        await anon_client.post(
            "/api/connections", json=conn_payload, headers=member_hdr
        )
    ).status_code == 403
    c_ok = await anon_client.post(
        "/api/connections", json=conn_payload, headers=mod_hdr
    )
    assert c_ok.status_code == 200
    cid = c_ok.json()["id"]
    assert (
        await anon_client.delete(f"/api/connections/{cid}", headers=member_hdr)
    ).status_code == 403
    assert (
        await anon_client.delete(f"/api/connections/{cid}", headers=mod_hdr)
    ).status_code == 200


async def test_editorial_feedback_rbac_and_pipeline_readonly_for_moderators(
    anon_client: AsyncClient,
    db_session: AsyncSession,
) -> None:
    """Admins and moderators can submit/resolve Human Feedback; only admins trigger pipelines."""
    u_member = User(
        name="Member",
        email="fb-member@example.com",
        password_hash=hash_password("MemberPass123"),
        role=UserRole.USER,
    )
    u_mod = User(
        name="Moderator",
        email="fb-mod@example.com",
        password_hash=hash_password("ModeratorPass123"),
        role=UserRole.MODERATOR,
    )
    u_admin = User(
        name="Admin",
        email="fb-admin@example.com",
        password_hash=hash_password("AdminPass123"),
        role=UserRole.ADMIN,
    )
    for u in (u_member, u_mod, u_admin):
        db_session.add(u)
    await db_session.commit()
    for u in (u_member, u_mod, u_admin):
        await db_session.refresh(u)

    member_hdr = {"Authorization": f"Bearer {create_access_token(u_member)}"}
    mod_hdr = {"Authorization": f"Bearer {create_access_token(u_mod)}"}
    admin_hdr = {"Authorization": f"Bearer {create_access_token(u_admin)}"}

    # Member & anon blocked from feedback
    assert (await anon_client.get("/api/admin/feedback")).status_code == 401
    assert (
        await anon_client.post(
            "/api/admin/feedback",
            json={"category": "data_quality", "message": "Should be blocked"},
            headers=member_hdr,
        )
    ).status_code == 403

    # Moderator submits editorial feedback
    created = await anon_client.post(
        "/api/admin/feedback",
        json={
            "category": "event_grouping",
            "target_name": "US strikes on Cuba",
            "message": "Group these regional reaction sub-events under the parent event.",
        },
        headers=mod_hdr,
    )
    assert created.status_code == 201
    fb = created.json()
    assert fb["author_email"] == "fb-mod@example.com"
    assert fb["author_role"] == "moderator"
    assert fb["status"] == "open"

    # Admin resolves it
    resolved = await anon_client.patch(
        f"/api/admin/feedback/{fb['id']}",
        json={"status": "resolved"},
        headers=admin_hdr,
    )
    assert resolved.status_code == 200
    assert resolved.json()["status"] == "resolved"
    assert resolved.json()["resolved_by_email"] == "fb-admin@example.com"

    # Moderator can read pipeline runs status; compute trigger endpoints are removed (K8s CronJobs only)
    assert (
        await anon_client.get("/api/system/pipeline-runs", headers=mod_hdr)
    ).status_code == 200
    assert (
        await anon_client.get("/api/system/quality-reports", headers=mod_hdr)
    ).status_code == 200
    assert (
        await anon_client.post("/api/system/quality-check", headers=mod_hdr)
    ).status_code in {404, 405}
    assert (
        await anon_client.post("/api/system/jobs/refresh_weights", headers=mod_hdr)
    ).status_code in {404, 405}
    assert (
        await anon_client.post("/api/admin/media-outlets/seed", headers=mod_hdr)
    ).status_code in {404, 405}


async def test_security_headers_request_id_sanitization_and_password_change_rate_limit(
    anon_client: AsyncClient,
) -> None:
    # Request-ID with injection characters must be replaced by a safe UUID hex
    resp = await anon_client.get(
        "/api/health", headers={"X-Request-ID": "bad\r\nInjected: yes"}
    )
    assert resp.status_code == 200
    assert "\r" not in resp.headers["x-request-id"]
    assert resp.headers["x-request-id"] != "bad\r\nInjected: yes"
    assert "default-src 'none'" in resp.headers["content-security-policy"]
    assert resp.headers["x-permitted-cross-domain-policies"] == "none"

    # Change-password rate limit enforces 429 after 10 bad attempts
    reset_rate_limits()
    reg = await anon_client.post(
        "/api/auth/register",
        json={
            "name": "Rate Test",
            "email": "ratelimit-pw@example.com",
            "password": "ValidPassword123",
        },
    )
    tok = reg.json()["access_token"]
    hdr = {"Authorization": f"Bearer {tok}"}
    for _ in range(10):
        r = await anon_client.post(
            "/api/auth/change-password",
            json={
                "current_password": "WrongPassword123",
                "new_password": "AnotherValidPass123",
            },
            headers=hdr,
        )
        assert r.status_code == 400
    r11 = await anon_client.post(
        "/api/auth/change-password",
        json={
            "current_password": "WrongPassword123",
            "new_password": "AnotherValidPass123",
        },
        headers=hdr,
    )
    assert r11.status_code == 429
