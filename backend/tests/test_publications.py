"""Tests for Publication CRUD, MENTIONS connections, and event publication pagination."""

import pytest
from httpx import AsyncClient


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
                "published_at": "2026-12-28T17:00:00",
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
                "published_at": "2026-12-28T18:00:00",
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
