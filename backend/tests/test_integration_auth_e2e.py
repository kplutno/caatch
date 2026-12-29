"""End-to-end authenticated test across Auth, RBAC, Admin Moderation, Precomputed Feed & Public Read."""

from datetime import UTC, datetime, timedelta

import pytest
from httpx import AsyncClient
from sqlmodel.ext.asyncio.session import AsyncSession

from app.models.connection import Connection, ConnectionLabel
from app.models.entity import Entity, EntityType
from app.models.user import User, UserRole
from app.services.security import CSRF_HEADER_NAME, hash_password

pytestmark = pytest.mark.asyncio


async def test_end_to_end_authenticated_moderation_and_public_feed(
    anon_client: AsyncClient,
    db_session: AsyncSession,
) -> None:
    """Exercise full thin-API flow: Admin login -> bio edit -> public precomputed feed -> member RBAC."""
    now = datetime.now(UTC).replace(tzinfo=None)

    admin = User(
        name="Caatch Admin",
        email="admin@example.com",
        password_hash=hash_password("TestAdminFixture99"),
        role=UserRole.ADMIN,
    )
    db_session.add(admin)

    kaczynski = Entity(
        type=EntityType.person,
        name="Jarosław Kaczyński",
        description="Public figure mentioned in Warsaw coverage.",
        country_code="PL",
        country_name="Poland",
        occurred_at=datetime(1949, 6, 18),
        relevance_score=42.0,
        connection_count=3,
        ingested_at=now,
    )
    pis = Entity(
        type=EntityType.organization,
        name="Law and Justice",
        country_code="PL",
        ingested_at=now,
    )
    ev_reliable = Entity(
        type=EntityType.event,
        name="Warsaw Parliamentary Debate",
        country_code="PL",
        occurred_at=now - timedelta(hours=3),
        ingested_at=now,
    )
    ev_tabloid = Entity(
        type=EntityType.event,
        name="Unverified Tabloid Rumor",
        country_code="PL",
        occurred_at=now - timedelta(hours=3),
        ingested_at=now,
    )
    for ent in (kaczynski, pis, ev_reliable, ev_tabloid):
        db_session.add(ent)
    await db_session.flush()

    # Precomputed link weights/freshness written by batch `caatch-graph-maintenance` CronJob
    db_session.add_all(
        [
            Connection(
                source_id=kaczynski.id,
                target_id=pis.id,
                source_type="person",
                target_type="organization",
                label=ConnectionLabel.MEMBER_OF,
                weight=0.65,
                freshness=0.42,
                weight_updated_at=now,
            ),
            Connection(
                source_id=kaczynski.id,
                target_id=ev_reliable.id,
                source_type="person",
                target_type="event",
                label=ConnectionLabel.ATTENDED,
                weight=2.4,
                freshness=0.92,
                smart_rank_score=2.2,
                weight_updated_at=now,
            ),
            Connection(
                source_id=kaczynski.id,
                target_id=ev_tabloid.id,
                source_type="person",
                target_type="event",
                label=ConnectionLabel.ATTENDED,
                weight=0.7,
                freshness=0.50,
                smart_rank_score=0.6,
                weight_updated_at=now,
            ),
        ]
    )
    await db_session.commit()

    # 1. Admin signs in via cookie + CSRF
    login = await anon_client.post(
        "/api/auth/login",
        json={"email": "admin@example.com", "password": "TestAdminFixture99"},
    )
    assert login.status_code == 200
    csrf_hdr = {CSRF_HEADER_NAME: login.json()["csrf_token"]}

    # 2. Admin curates Jarosław Kaczyński's placeholder biography (locking origin='manual')
    patch_bio = await anon_client.patch(
        f"/api/admin/entities/{kaczynski.id}",
        json={
            "description": "Polish politician, leader of Law and Justice (PiS), and former Prime Minister of Poland."
        },
        headers=csrf_hdr,
    )
    assert patch_bio.status_code == 200
    assert patch_bio.json()["origin"] == "manual"

    # 3. Public People Feed reads precomputed scores & returns reliable event ranked first
    feed = await anon_client.get(
        "/api/persons",
        params={
            "scope": "POLAND",
            "sort": "relevance",
            "include_connections": "true",
            "include_breakdown": "false",
            "connection_entity_type": "event",
            "dynamic_connections": "true",
            "max_connections_per_entity": 3,
        },
    )
    assert feed.status_code == 200
    items = feed.json()["items"]
    assert len(items) == 1
    jk = items[0]
    assert jk["name"] == "Jarosław Kaczyński"
    assert jk["description"].startswith("Polish politician")
    assert len(jk["top_connections"]) == 2
    assert jk["top_connections"][0]["counterpart_name"] == "Warsaw Parliamentary Debate"
    assert jk["top_connections"][0]["weight"] > jk["top_connections"][1]["weight"]

    # 4. Admin signs out; regular user registers and is blocked (403) from /api/admin/*
    await anon_client.post("/api/auth/logout", headers=csrf_hdr)
    reg = await anon_client.post(
        "/api/auth/register",
        json={
            "name": "Regular Reader",
            "email": "reader@example.com",
            "password": "ReaderPassword123",
        },
    )
    assert reg.status_code == 201
    assert (await anon_client.get("/api/admin/overview")).status_code == 403
