import uuid
from datetime import datetime

import pytest
from httpx import AsyncClient
from sqlmodel.ext.asyncio.session import AsyncSession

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
