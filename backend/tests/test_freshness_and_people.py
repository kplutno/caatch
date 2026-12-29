"""Tests for thin-API precomputed relevance sorting and dynamic connection slicing."""

import uuid
from datetime import UTC, datetime, timedelta

import pytest
from httpx import AsyncClient
from sqlmodel import select
from sqlmodel.ext.asyncio.session import AsyncSession

from app.models.connection import Connection
from app.models.entity import Entity


@pytest.mark.asyncio
async def test_persons_sorted_by_precomputed_relevance_and_include_connections(
    client: AsyncClient,
    db_session: AsyncSession,
) -> None:
    now = datetime.now(UTC).replace(tzinfo=None)
    p_recent = (
        await client.post("/api/persons", json={"name": "Active Leader"})
    ).json()
    p_old = (
        await client.post(
            "/api/persons",
            json={"name": "Historical Leader", "ended_at": "1950-01-01T00:00:00"},
        )
    ).json()
    p_none = (
        await client.post("/api/persons", json={"name": "Unlinked Person"})
    ).json()

    ev_2026 = (
        await client.post(
            "/api/events",
            json={
                "name": "2026 Climate Summit",
                "occurred_at": "2026-11-01T00:00:00",
                "ended_at": "2026-11-05T00:00:00",
            },
        )
    ).json()
    ev_1919 = (
        await client.post(
            "/api/events",
            json={"name": "1919 Treaty", "occurred_at": "1919-06-28T00:00:00"},
        )
    ).json()
    org = (await client.post("/api/organizations", json={"name": "Global Org"})).json()

    await client.post(
        "/api/connections",
        json={
            "source_id": p_recent["id"],
            "target_id": ev_2026["id"],
            "label": "ATTENDED",
        },
    )
    await client.post(
        "/api/connections",
        json={
            "source_id": p_recent["id"],
            "target_id": org["id"],
            "label": "MEMBER_OF",
            "start_time": "2020-01-01T00:00:00",
        },
    )
    await client.post(
        "/api/connections",
        json={
            "source_id": p_old["id"],
            "target_id": ev_1919["id"],
            "label": "ATTENDED",
        },
    )

    # Precomputed scores written offline by `caatch-graph-maintenance` CronJob
    ent_recent = await db_session.get(Entity, uuid.UUID(p_recent["id"]))
    ent_old = await db_session.get(Entity, uuid.UUID(p_old["id"]))
    assert ent_recent is not None and ent_old is not None
    ent_recent.connection_count = 2
    ent_recent.relevance_score = 4.5
    ent_old.connection_count = 1
    ent_old.relevance_score = 0.6
    db_session.add_all([ent_recent, ent_old])

    for conn_row in (await db_session.exec(select(Connection))).all():
        if str(conn_row.target_id) == ev_2026["id"]:
            conn_row.weight = 2.4
            conn_row.freshness = 0.92
        elif str(conn_row.target_id) == org["id"]:
            conn_row.weight = 0.65
            conn_row.freshness = 0.42
        else:
            conn_row.weight = 0.25
            conn_row.freshness = 0.05
        conn_row.weight_updated_at = now
        db_session.add(conn_row)
    await db_session.commit()

    resp = await client.get(
        "/api/persons?sort=relevance&include_connections=true&include_sources=true"
    )
    assert resp.status_code == 200
    items = resp.json()["items"]
    assert [x["id"] for x in items] == [p_recent["id"], p_old["id"], p_none["id"]]

    top = items[0]
    assert top["connection_count"] == 2
    assert top["relevance_score"] > items[1]["relevance_score"] > 0
    assert top["connection_breakdown"] == {"event": 1, "organization": 1}
    assert len(top["top_connections"]) == 2
    assert top["top_connections"][0]["weight"] >= top["top_connections"][1]["weight"]


@pytest.mark.asyncio
async def test_dynamic_freshest_events_gives_up_to_10_for_active_and_fewer_for_old(
    client: AsyncClient,
    db_session: AsyncSession,
) -> None:
    now = datetime.now(UTC).replace(tzinfo=None)
    p_active = (await client.post("/api/persons", json={"name": "Very Active"})).json()
    p_rare = (
        await client.post("/api/persons", json={"name": "Historical Only"})
    ).json()

    for i in range(12):
        ev = (
            await client.post(
                "/api/events",
                json={
                    "name": f"Breaking Event {i}",
                    "occurred_at": (now - timedelta(hours=i)).isoformat(),
                },
            )
        ).json()
        await client.post(
            "/api/connections",
            json={
                "source_id": p_active["id"],
                "target_id": ev["id"],
                "label": "ATTENDED",
            },
        )

    for i in range(5):
        ev = (
            await client.post(
                "/api/events",
                json={
                    "name": f"Old Treaty {i}",
                    "occurred_at": f"194{i + 1}-05-01T00:00:00",
                },
            )
        ).json()
        await client.post(
            "/api/connections",
            json={
                "source_id": p_rare["id"],
                "target_id": ev["id"],
                "label": "ATTENDED",
            },
        )

    # Set precomputed freshness values as written by batch `refresh_weights`
    for conn_row in (await db_session.exec(select(Connection))).all():
        if str(conn_row.source_id) == p_active["id"]:
            conn_row.freshness = 0.88
            conn_row.weight = 2.0
        else:
            conn_row.freshness = 0.05
            conn_row.weight = 0.15
        conn_row.weight_updated_at = now
        db_session.add(conn_row)
    await db_session.commit()

    resp = await client.get(
        "/api/persons?sort=relevance&include_connections=true"
        "&connection_entity_type=event&dynamic_connections=true&max_connections_per_entity=10"
    )
    assert resp.status_code == 200
    by_id = {p["id"]: p for p in resp.json()["items"]}

    assert len(by_id[p_active["id"]]["top_connections"]) == 10
    assert len(by_id[p_rare["id"]]["top_connections"]) == 2
