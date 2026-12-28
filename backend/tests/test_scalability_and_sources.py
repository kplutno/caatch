import uuid
from datetime import datetime

import pytest
from httpx import AsyncClient
from sqlmodel.ext.asyncio.session import AsyncSession

from app.models.source import SourceReference

pytestmark = pytest.mark.asyncio


async def test_cursor_pagination_walks_all_items_deterministically(
    client: AsyncClient,
):
    names = ["Delta", "Alpha", "Charlie", "Bravo", "Echo"]
    for name in names:
        resp = await client.post("/api/events", json={"name": name})
        assert resp.status_code == 200

    collected: list[str] = []
    cursor: str | None = None
    pages = 0
    while True:
        url = "/api/events?page_size=2" + (f"&cursor={cursor}" if cursor else "")
        resp = await client.get(url)
        assert resp.status_code == 200
        body = resp.json()
        collected.extend(item["name"] for item in body["items"])
        cursor = body["next_cursor"]
        pages += 1
        if cursor is None:
            break

    assert collected == sorted(names)
    assert pages == 3


async def test_invalid_cursor_returns_400(client: AsyncClient):
    resp = await client.get("/api/events?cursor=not-valid-base64!")
    assert resp.status_code == 400


async def test_event_occurred_at_date_range_filtering(client: AsyncClient):
    events = [
        ("Treaty of Versailles", "1919-06-28T00:00:00"),
        ("Yalta Conference", "1945-02-04T00:00:00"),
        ("Maastricht Treaty", "1992-02-07T00:00:00"),
    ]
    for name, dt in events:
        resp = await client.post("/api/events", json={"name": name, "occurred_at": dt})
        assert resp.status_code == 200
        assert resp.json()["occurred_at"] == dt

    resp = await client.get(
        "/api/events?occurred_from=1940-01-01T00:00:00&occurred_to=1960-01-01T00:00:00"
    )
    assert resp.status_code == 200
    items = resp.json()["items"]
    assert len(items) == 1
    assert items[0]["name"] == "Yalta Conference"


async def test_network_max_nodes_guard_caps_supernodes(client: AsyncClient):
    hub = (await client.post("/api/places", json={"name": "Superhub Place"})).json()
    for i in range(8):
        p = (await client.post("/api/persons", json={"name": f"Person {i}"})).json()
        await client.post(
            "/api/connections",
            json={"source_id": p["id"], "target_id": hub["id"], "label": "LOCATED_IN"},
        )

    resp = await client.get(f"/api/entities/{hub['id']}/network?depth=1&max_nodes=4")
    assert resp.status_code == 200
    data = resp.json()
    assert len(data["nodes"]) <= 4


async def test_source_reference_endpoints_and_cascade_delete(
    client: AsyncClient, db_session: AsyncSession
):
    ev = (await client.post("/api/events", json={"name": "Yalta Conference"})).json()
    p = (await client.post("/api/persons", json={"name": "Winston Churchill"})).json()
    conn = (
        await client.post(
            "/api/connections",
            json={"source_id": p["id"], "target_id": ev["id"], "label": "ATTENDED"},
        )
    ).json()

    now = datetime(2026, 12, 28, 12, 0, 0)
    db_session.add(
        SourceReference(
            id=uuid.uuid4(),
            target_type="event",
            target_id=uuid.UUID(ev["id"]),
            source_name="wikidata",
            external_id="Q161227",
            url="https://www.wikidata.org/wiki/Q161227",
            title="Wikidata: Yalta Conference",
            revision_id="12345",
            fetched_at=now,
        )
    )
    db_session.add(
        SourceReference(
            id=uuid.uuid4(),
            target_type="connection",
            target_id=uuid.UUID(conn["id"]),
            source_name="wikidata_reference",
            external_id="Q161227#P710",
            url="https://history.state.gov/milestones/yalta",
            title="Office of the Historian",
            revision_id="12345",
            fetched_at=now,
        )
    )
    await db_session.commit()

    # Query entity sources
    ev_sources = await client.get(f"/api/entities/{ev['id']}/sources")
    assert ev_sources.status_code == 200
    assert len(ev_sources.json()) == 1
    assert ev_sources.json()[0]["url"] == "https://www.wikidata.org/wiki/Q161227"

    # Query connection sources
    conn_sources = await client.get(f"/api/connections/{conn['id']}/sources")
    assert conn_sources.status_code == 200
    assert len(conn_sources.json()) == 1
    assert conn_sources.json()[0]["url"] == "https://history.state.gov/milestones/yalta"

    # Query global paginated /api/sources endpoint
    all_sources = await client.get("/api/sources?source_name=wikidata")
    assert all_sources.status_code == 200
    assert all_sources.json()["total"] == 1

    # Deleting the event cascades its sources
    del_resp = await client.delete(f"/api/events/{ev['id']}")
    assert del_resp.status_code == 200
    after_del = await client.get(f"/api/entities/{ev['id']}/sources")
    assert after_del.json() == []


async def test_events_freshness_sort_and_inline_sources(
    client: AsyncClient, db_session: AsyncSession
):
    old_ev = (
        await client.post(
            "/api/events",
            json={"name": "Treaty of Versailles", "occurred_at": "1919-06-28T00:00:00"},
        )
    ).json()
    new_ev = (
        await client.post(
            "/api/events",
            json={
                "name": "Yalta Conference",
                "occurred_at": "1945-02-04T00:00:00",
                "ended_at": "1945-02-11T00:00:00",
            },
        )
    ).json()
    assert new_ev["ended_at"] == "1945-02-11T00:00:00"
    undated_ev = (
        await client.post("/api/events", json={"name": "Undated Event"})
    ).json()

    db_session.add(
        SourceReference(
            id=uuid.uuid4(),
            target_type="event",
            target_id=uuid.UUID(new_ev["id"]),
            source_name="wikipedia",
            external_id="Maastricht Treaty",
            url="https://en.wikipedia.org/wiki/Maastricht_Treaty",
            title="Wikipedia: Maastricht Treaty",
            revision_id="555",
            fetched_at=datetime(2026, 12, 28, 12, 0, 0),
        )
    )
    await db_session.commit()

    resp = await client.get("/api/events?sort=freshness&include_sources=true")
    assert resp.status_code == 200
    items = resp.json()["items"]
    assert [x["id"] for x in items] == [new_ev["id"], old_ev["id"], undated_ev["id"]]
    assert len(items[0]["sources"]) == 1
    assert (
        items[0]["sources"][0]["url"]
        == "https://en.wikipedia.org/wiki/Maastricht_Treaty"
    )
    assert items[1]["sources"] == []
