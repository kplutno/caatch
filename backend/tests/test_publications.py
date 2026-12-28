import uuid
from datetime import datetime

import pytest
from httpx import AsyncClient
from sqlmodel.ext.asyncio.session import AsyncSession

from app.models.source import SourceReference


@pytest.mark.asyncio
async def test_publication_crud_mentions_and_event_publications_pagination(
    client: AsyncClient,
):
    """Create publications, link them via MENTIONS to an event, and paginate /events/{id}/publications."""
    ev = (
        await client.post(
            "/api/events",
            json={
                "name": "Warsaw NATO Ministerial",
                "occurred_at": "2026-12-28T15:00:00",
            },
        )
    ).json()

    pub1 = (
        await client.post(
            "/api/publications",
            json={
                "name": "Reuters: NATO ministers agree on eastern defense",
                "url": "https://reuters.com/world/nato-ministerial-2026",
                "publisher": "Reuters",
                "occurred_at": "2026-12-28T17:00:00",
            },
        )
    ).json()
    pub2 = (
        await client.post(
            "/api/publications",
            json={
                "name": "PAP: Allied talks conclude in Warsaw",
                "url": "https://pap.pl/nato-warsaw-2026",
                "publisher": "PAP",
                "occurred_at": "2026-12-28T18:00:00",
            },
        )
    ).json()

    for pub in (pub1, pub2):
        c_resp = await client.post(
            "/api/connections",
            json={
                "source_id": pub["id"],
                "target_id": ev["id"],
                "label": "MENTIONS",
                "description": "Reports on event",
            },
        )
        assert c_resp.status_code == 200

    # List publications
    list_resp = await client.get("/api/publications?page=1&page_size=10")
    assert list_resp.status_code == 200
    assert list_resp.json()["total"] == 2

    # SQL-paginated publications mentioning this event
    ev_pubs = await client.get(
        f"/api/events/{ev['id']}/publications?page=1&page_size=1"
    )
    assert ev_pubs.status_code == 200
    data = ev_pubs.json()
    assert data["total"] == 2
    assert data["total_pages"] == 2
    assert data["items"][0]["counterpart_type"] == "publication"
    assert data["items"][0]["counterpart_publisher"] in {"Reuters", "PAP"}
    assert data["items"][0]["counterpart_url"].startswith("https://")


@pytest.mark.asyncio
async def test_promote_sources_to_publications_backfill(
    client: AsyncClient,
    db_session: AsyncSession,
):
    """POST /api/system/promote-publications turns gdelt_news sources into Publication entities."""
    ev = (
        await client.post(
            "/api/events",
            json={
                "name": "Brussels Council 2026",
                "occurred_at": "2026-12-28T12:00:00",
            },
        )
    ).json()
    db_session.add(
        SourceReference(
            target_type="event",
            target_id=uuid.UUID(ev["id"]),
            source_name="gdelt_news",
            external_id="evt-1",
            url="https://www.politico.eu/article/brussels-council/?utm_source=test",
            title="politico.eu: EU leaders meet in Brussels",
            fetched_at=datetime(2026, 12, 28, 12, 30),
        )
    )
    await db_session.commit()

    resp = await client.post("/api/system/promote-publications")
    assert resp.status_code == 200
    stats = resp.json()
    assert stats["publications_created"] == 1
    assert stats["mentions_created"] == 1

    ev_pubs = (await client.get(f"/api/events/{ev['id']}/publications")).json()
    assert ev_pubs["total"] == 1
    item = ev_pubs["items"][0]
    assert item["counterpart_publisher"] == "Politico Europe"
    assert item["counterpart_url"] == "https://politico.eu/article/brussels-council"
