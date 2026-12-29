"""Full authenticated end-to-end integration test across Auth, RBAC, Media Reliability, Quality & Public Feed."""

from datetime import UTC, datetime, timedelta

import pytest
from httpx import AsyncClient
from sqlmodel.ext.asyncio.session import AsyncSession

from app.models.connection import Connection, ConnectionLabel
from app.models.entity import Entity, EntityType
from app.models.user import User, UserRole
from app.services.security import CSRF_HEADER_NAME, hash_password

pytestmark = pytest.mark.asyncio


async def test_end_to_end_authenticated_moderation_media_weighting_and_public_feed(
    anon_client: AsyncClient,
    db_session: AsyncSession,
) -> None:
    """Exercise full app flow: Admin login -> media rating -> source-weighted ranking -> quality check -> member RBAC -> public feed."""
    now = datetime.now(UTC).replace(tzinfo=None)

    # 1. Seed bootstrap admin & sample Polish political entities + two competing news sources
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
    pub_reuters = Entity(
        type=EntityType.publication,
        name="Reuters: Warsaw Parliamentary Debate",
        url="https://www.reuters.com/world/europe/warsaw-debate",
        publisher="Reuters",
        published_at=now - timedelta(hours=2),
        ingested_at=now,
    )
    pub_tabloid = Entity(
        type=EntityType.publication,
        name="Daily Mail: Rumor",
        url="https://www.dailymail.co.uk/news/rumor",
        publisher="Daily Mail",
        published_at=now - timedelta(hours=2),
        ingested_at=now,
    )
    for ent in (kaczynski, pis, ev_reliable, ev_tabloid, pub_reuters, pub_tabloid):
        db_session.add(ent)
    await db_session.flush()

    for src, dst, lbl in [
        (kaczynski.id, pis.id, ConnectionLabel.MEMBER_OF),
        (kaczynski.id, ev_reliable.id, ConnectionLabel.ATTENDED),
        (kaczynski.id, ev_tabloid.id, ConnectionLabel.ATTENDED),
        (pub_reuters.id, ev_reliable.id, ConnectionLabel.MENTIONS),
        (pub_tabloid.id, ev_tabloid.id, ConnectionLabel.MENTIONS),
    ]:
        db_session.add(Connection(source_id=src, target_id=dst, label=lbl))
    await db_session.commit()

    # 2. Admin signs in via cookie + CSRF
    login = await anon_client.post(
        "/api/auth/login",
        json={"email": "admin@example.com", "password": "TestAdminFixture99"},
    )
    assert login.status_code == 200
    csrf_hdr = {CSRF_HEADER_NAME: login.json()["csrf_token"]}

    # 3. Admin seeds media outlets (Reuters=0.96 high vs Daily Mail=0.42 low) and refreshes weights
    seed = await anon_client.post("/api/admin/media-outlets/seed", headers=csrf_hdr)
    assert seed.status_code == 200
    assert seed.json()["publications_matched"] == 2

    weights = await anon_client.post("/api/system/refresh-weights", headers=csrf_hdr)
    assert weights.status_code == 200

    # 4. Admin curates Jarosław Kaczyński's placeholder biography (locking origin='manual')
    patch_bio = await anon_client.patch(
        f"/api/admin/entities/{kaczynski.id}",
        json={
            "description": "Polish politician, leader of Law and Justice (PiS), and former Prime Minister of Poland."
        },
        headers=csrf_hdr,
    )
    assert patch_bio.status_code == 200
    assert patch_bio.json()["origin"] == "manual"

    # 5. Admin runs 13-check quality evaluation
    qc = await anon_client.post("/api/system/quality-check", headers=csrf_hdr)
    assert qc.status_code == 200
    assert len(qc.json()["checks"]) == 13

    # 6. Public People Feed returns Jarosław Kaczyński with reliable event ranked ABOVE tabloid event!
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
    assert jk["top_connections"][0]["freshness"] > jk["top_connections"][1]["freshness"]
    assert jk["top_connections"][0]["weight"] > jk["top_connections"][1]["weight"]

    # 7. Admin signs out; regular user registers and is blocked (403) from /api/admin/*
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
