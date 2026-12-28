import uuid
from datetime import datetime

import pytest
from httpx import AsyncClient

from app.models.connection import Connection, ConnectionLabel
from app.models.entity import Entity, EntityType
from app.services.freshness import evaluate_connection_freshness


def test_freshness_policy_weights_recent_event_heavier_than_old_event() -> None:
    now = datetime(2026, 12, 28, 0, 0, 0)
    person = Entity(id=uuid.uuid4(), type=EntityType.person, name="Leader")
    recent_ev = Entity(
        id=uuid.uuid4(),
        type=EntityType.event,
        name="2026 Summit",
        occurred_at=datetime(2026, 10, 1),
        ended_at=datetime(2026, 10, 3),
    )
    old_ev = Entity(
        id=uuid.uuid4(),
        type=EntityType.event,
        name="1945 Summit",
        occurred_at=datetime(1945, 2, 4),
        ended_at=datetime(1945, 2, 11),
    )
    c_recent = Connection(
        source_id=person.id, target_id=recent_ev.id, label=ConnectionLabel.ATTENDED
    )
    c_old = Connection(
        source_id=person.id, target_id=old_ev.id, label=ConnectionLabel.ATTENDED
    )

    s_recent = evaluate_connection_freshness(person, c_recent, recent_ev, now=now)
    s_old = evaluate_connection_freshness(person, c_old, old_ev, now=now)

    assert s_recent.freshness > 0.95
    assert s_old.freshness < 0.20
    assert s_recent.weight > s_old.weight * 4


def test_ongoing_org_membership_scores_heavier_than_ended_membership() -> None:
    now = datetime(2026, 12, 28, 0, 0, 0)
    alive_person = Entity(id=uuid.uuid4(), type=EntityType.person, name="Active Member")
    org = Entity(id=uuid.uuid4(), type=EntityType.organization, name="Council")

    c_ongoing = Connection(
        source_id=alive_person.id,
        target_id=org.id,
        label=ConnectionLabel.MEMBER_OF,
        start_time=datetime(2015, 1, 1),
        end_time=None,
    )
    c_ended = Connection(
        source_id=alive_person.id,
        target_id=org.id,
        label=ConnectionLabel.MEMBER_OF,
        start_time=datetime(1980, 1, 1),
        end_time=datetime(1990, 1, 1),
    )

    s_ongoing = evaluate_connection_freshness(alive_person, c_ongoing, org, now=now)
    s_ended = evaluate_connection_freshness(alive_person, c_ended, org, now=now)

    assert s_ongoing.is_ongoing is True
    assert s_ongoing.freshness == 1.0
    assert s_ended.is_ongoing is False
    assert s_ongoing.weight > s_ended.weight


@pytest.mark.asyncio
async def test_persons_sorted_by_weighted_relevance_and_include_connections(
    client: AsyncClient,
) -> None:
    # Person A: 1 recent 2026 event + 1 ongoing org membership -> highest score
    p_recent = (
        await client.post("/api/persons", json={"name": "Active Leader"})
    ).json()
    # Person B: 1 old 1919 event -> lower score than Person A
    p_old = (
        await client.post(
            "/api/persons",
            json={"name": "Historical Leader", "ended_at": "1950-01-01T00:00:00"},
        )
    ).json()
    # Person C: 0 connections -> lowest score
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
