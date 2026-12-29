import uuid
from datetime import datetime

import pytest
from httpx import AsyncClient
from sqlmodel import select
from sqlmodel.ext.asyncio.session import AsyncSession

from app.models.connection import Connection
from app.models.source import SourceReference


@pytest.mark.asyncio
async def test_person_detail_endpoint_returns_enriched_connections_and_sources(
    client: AsyncClient,
    db_session: AsyncSession,
):
    """GET /api/persons/{id} returns bio, location, weighted links, and provenance."""
    p_resp = await client.post(
        "/api/persons",
        json={
            "name": "Donald Tusk",
            "description": "Prime Minister of Poland",
            "country_code": "PL",
            "country_name": "Poland",
            "city": "Gdańsk",
        },
    )
    assert p_resp.status_code == 200
    pid = p_resp.json()["id"]

    ev_resp = await client.post(
        "/api/events",
        json={
            "name": "EU Summit 2025",
            "description": "European Council leaders meeting",
            "country_code": "BE",
            "country_name": "Belgium",
            "city": "Brussels",
            "occurred_at": "2025-10-20T00:00:00",
        },
    )
    assert ev_resp.status_code == 200
    eid = ev_resp.json()["id"]

    conn_resp = await client.post(
        "/api/connections",
        json={
            "source_id": pid,
            "target_id": eid,
            "label": "ATTENDED",
            "description": "Participant",
        },
    )
    assert conn_resp.status_code == 200

    # Simulate batch-computed weight written by caatch-graph-maintenance
    for conn_row in (await db_session.exec(select(Connection))).all():
        conn_row.weight = 1.65
        conn_row.freshness = 0.82
        conn_row.weight_updated_at = datetime(2026, 12, 28, 12, 0)
        db_session.add(conn_row)

    db_session.add(
        SourceReference(
            target_type="person",
            target_id=uuid.UUID(pid),
            source_name="wikipedia",
            external_id="Donald Tusk",
            url="https://en.wikipedia.org/wiki/Donald_Tusk",
            title="Wikipedia: Donald Tusk",
            fetched_at=datetime(2026, 12, 28, 12, 0),
        )
    )
    await db_session.commit()

    detail_resp = await client.get(
        f"/api/persons/{pid}?include_sources=true&include_connections=true"
    )
    assert detail_resp.status_code == 200
    data = detail_resp.json()
    assert data["name"] == "Donald Tusk"
    assert data["city"] == "Gdańsk"
    assert data["country_code"] == "PL"
    assert len(data["sources"]) == 1
    assert data["sources"][0]["source_name"] == "wikipedia"
    assert len(data["top_connections"]) == 1
    conn = data["top_connections"][0]
    assert conn["counterpart_name"] == "EU Summit 2025"
    assert conn["counterpart_city"] == "Brussels"
    assert conn["counterpart_country_name"] == "Belgium"
    assert conn["weight"] > 0


@pytest.mark.asyncio
async def test_person_connections_database_pagination_and_type_filter(
    client: AsyncClient,
):
    """GET /api/persons/{id}/connections pages in SQL and filters by entity_type."""
    pid = (
        await client.post(
            "/api/persons",
            json={"name": "Paginated Person", "description": "Bio"},
        )
    ).json()["id"]

    # Create 3 events with distinct dates + 1 organization
    for idx, dt in enumerate(
        ("2023-01-01T00:00:00", "2025-06-01T00:00:00", "2024-03-01T00:00:00"), start=1
    ):
        eid = (
            await client.post(
                "/api/events",
                json={"name": f"Event {idx}", "occurred_at": dt},
            )
        ).json()["id"]
        assert (
            await client.post(
                "/api/connections",
                json={"source_id": pid, "target_id": eid, "label": "ATTENDED"},
            )
        ).status_code == 200

    oid = (await client.post("/api/organizations", json={"name": "Org Alpha"})).json()[
        "id"
    ]
    assert (
        await client.post(
            "/api/connections",
            json={
                "source_id": pid,
                "target_id": oid,
                "label": "MEMBER_OF",
                "start_time": "2026-01-01T00:00:00",
            },
        )
    ).status_code == 200

    # Page 1 (size 2): Org Alpha (2026) then Event 2 (2025)
    p1 = await client.get(f"/api/persons/{pid}/connections?page=1&page_size=2")
    assert p1.status_code == 200
    d1 = p1.json()
    assert d1["total"] == 4
    assert d1["total_pages"] == 2
    assert [i["counterpart_name"] for i in d1["items"]] == ["Org Alpha", "Event 2"]

    # Page 2 (size 2): Event 3 (2024) then Event 1 (2023)
    p2 = await client.get(f"/api/persons/{pid}/connections?page=2&page_size=2")
    assert p2.status_code == 200
    d2 = p2.json()
    assert d2["total"] == 4
    assert [i["counterpart_name"] for i in d2["items"]] == ["Event 3", "Event 1"]

    # Filter by entity_type=event
    ev_only = await client.get(
        f"/api/persons/{pid}/connections?entity_type=event&page=1&page_size=2"
    )
    assert ev_only.status_code == 200
    ev_data = ev_only.json()
    assert ev_data["total"] == 3
    assert ev_data["total_pages"] == 2
    assert [i["counterpart_name"] for i in ev_data["items"]] == ["Event 2", "Event 3"]

    # Incoming MENTIONS from a publication + bidirectional "all" tab + mutation cache invalidation
    pub_resp = await client.post(
        "/api/publications",
        json={
            "name": "Breaking Summit Analysis",
            "url": "https://example.org/breaking-summit",
            "publisher": "Example News",
            "published_at": "2026-06-15T12:00:00",
        },
    )
    assert pub_resp.status_code == 200
    pub_id = pub_resp.json()["id"]
    assert (
        await client.post(
            "/api/connections",
            json={
                "source_id": pub_id,
                "target_id": pid,
                "label": "MENTIONS",
            },
        )
    ).status_code == 200

    # Cache must be invalidated by POST /api/connections -> total now 5
    all_after = await client.get(
        f"/api/persons/{pid}/connections?page=1&page_size=15&include_sources=true"
    )
    assert all_after.status_code == 200
    assert all_after.json()["total"] == 5

    # Publications tab (incoming-only pruned path) returns the publication with 0 COUNT query
    pub_only = await client.get(
        f"/api/persons/{pid}/connections?entity_type=publication&page=1&page_size=15"
    )
    assert pub_only.status_code == 200
    assert pub_only.json()["total"] == 1
    assert pub_only.json()["items"][0]["counterpart_name"] == "Breaking Summit Analysis"

    # Impossible pair (person -> person) short-circuits cleanly to empty page
    person_only = await client.get(
        f"/api/persons/{pid}/connections?entity_type=person&page=1&page_size=15"
    )
    assert person_only.status_code == 200
    assert person_only.json()["total"] == 0
    assert person_only.json()["items"] == []


@pytest.mark.asyncio
async def test_event_detail_returns_description_and_optional_sources(
    client: AsyncClient,
    db_session: AsyncSession,
):
    """GET /api/events/{id}?include_sources=true returns description and provenance."""
    ev = (
        await client.post(
            "/api/events",
            json={
                "name": "Warsaw Security Forum",
                "description": "Annual European defense and security conference.",
                "country_code": "PL",
                "country_name": "Poland",
                "city": "Warsaw",
                "occurred_at": "2026-10-05T09:00:00",
            },
        )
    ).json()

    db_session.add(
        SourceReference(
            target_type="event",
            target_id=uuid.UUID(ev["id"]),
            source_name="gdelt_news",
            external_id="ev-src-1",
            url="https://example.org/warsaw-security-forum",
            title="Example: Warsaw Security Forum opens",
            fetched_at=datetime(2026, 10, 5, 10, 0),
        )
    )
    await db_session.commit()

    resp = await client.get(f"/api/events/{ev['id']}?include_sources=true")
    assert resp.status_code == 200
    data = resp.json()
    assert data["name"] == "Warsaw Security Forum"
    assert "defense and security" in data["description"]
    assert len(data["sources"]) == 1
    assert data["sources"][0]["url"] == "https://example.org/warsaw-security-forum"
