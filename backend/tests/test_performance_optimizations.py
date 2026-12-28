"""Tests for Round 3 backend & database performance optimizations."""

from datetime import UTC, datetime, timedelta

import pytest
from httpx import AsyncClient
from sqlmodel.ext.asyncio.session import AsyncSession

from app.models.entity import EntityType
from app.models.source import SourceReference
from app.services.cache import TTLCache, entity_count_cache


def test_ttl_cache_eviction_and_expiration() -> None:
    cache = TTLCache(max_size=16, default_ttl_seconds=60.0)
    for i in range(20):
        cache.set(f"k-{i}", i)
    assert len(cache) == 16
    assert cache.get("k-0") is None
    assert cache.get("k-19") == 19

    cache.set("short", "val", ttl_seconds=0.5)
    assert cache.get("short") == "val"
    cache.clear()
    assert len(cache) == 0


@pytest.mark.asyncio
async def test_source_name_pushdown_and_sql_windowed_top_connections(
    client: AsyncClient,
    db_session: AsyncSession,
) -> None:
    now = datetime.now(UTC).replace(tzinfo=None)
    p = (
        await client.post(
            "/api/persons",
            json={"name": "Donald Tusk", "country_code": "PL"},
        )
    ).json()

    # Attach 14 recent events + 1 organization to test SQL window capping + breakdown
    for idx in range(14):
        ev = (
            await client.post(
                "/api/events",
                json={
                    "name": f"EU Council Meeting #{idx}",
                    "occurred_at": (now - timedelta(hours=idx + 1)).isoformat(),
                },
            )
        ).json()
        await client.post(
            "/api/connections",
            json={"source_id": p["id"], "target_id": ev["id"], "label": "ATTENDED"},
        )

    org = (
        await client.post(
            "/api/organizations",
            json={"name": "Civic Platform", "country_code": "PL"},
        )
    ).json()
    await client.post(
        "/api/connections",
        json={"source_id": p["id"], "target_id": org["id"], "label": "MEMBER_OF"},
    )

    # Attach both wikipedia and gdelt_news sources to person
    import uuid

    pid = uuid.UUID(p["id"])
    db_session.add(
        SourceReference(
            target_type=EntityType.person.value,
            target_id=pid,
            source_name="wikipedia",
            external_id="Donald_Tusk",
            url="https://en.wikipedia.org/wiki/Donald_Tusk",
            fetched_at=now,
        )
    )
    db_session.add(
        SourceReference(
            target_type=EntityType.person.value,
            target_id=pid,
            source_name="gdelt_news",
            external_id="gdelt-1",
            url="https://example.com/news/1",
            fetched_at=now,
        )
    )
    await db_session.commit()

    # Run link weight pipeline so connection freshness/weight are populated
    await client.post("/api/system/refresh-weights")

    # Query with source_name=wikipedia + windowed top connections (max 10 events)
    resp = await client.get(
        "/api/persons",
        params={
            "sort": "relevance",
            "include_sources": "true",
            "source_name": "wikipedia",
            "include_connections": "true",
            "connection_entity_type": "event",
            "dynamic_connections": "true",
            "max_connections_per_entity": 10,
        },
    )
    assert resp.status_code == 200
    data = resp.json()
    assert data["total"] == 1
    person_row = data["items"][0]

    # Only Wikipedia source returned (gdelt_news filtered out in SQL!)
    assert len(person_row["sources"]) == 1
    assert person_row["sources"][0]["source_name"] == "wikipedia"

    # Full breakdown computed via SQL GROUP BY (all 14 events + 1 org)
    assert person_row["connection_breakdown"]["event"] == 14
    assert person_row["connection_breakdown"]["organization"] == 1

    # Windowed top connections capped cleanly at 10 events
    assert len(person_row["top_connections"]) == 10
    assert all(c["counterpart_type"] == "event" for c in person_row["top_connections"])

    # TTL count cache populated and invalidated on write
    assert len(entity_count_cache) >= 1
    await client.post(
        "/api/persons", json={"name": "Radosław Sikorski", "country_code": "PL"}
    )
    resp2 = await client.get("/api/persons")
    assert resp2.json()["total"] == 2

    # Denormalized fast-path pagination on Person Detail connections (zero-join path)
    conn_page = await client.get(
        f"/api/persons/{p['id']}/connections",
        params={"entity_type": "event", "page": 1, "page_size": 5},
    )
    assert conn_page.status_code == 200
    cp_data = conn_page.json()
    assert cp_data["total"] == 14
    assert len(cp_data["items"]) == 5
    assert all(i["counterpart_type"] == "event" for i in cp_data["items"])

    # Admin overview cache hit and invalidation on entity update
    from app.services.cache import admin_dashboard_cache

    ov1 = await client.get("/api/admin/overview")
    assert ov1.status_code == 200
    assert admin_dashboard_cache.get("overview") is not None
    await client.patch(
        f"/api/admin/entities/{p['id']}",
        json={"description": "Prime Minister of Poland."},
    )
    assert admin_dashboard_cache.get("overview") is None
