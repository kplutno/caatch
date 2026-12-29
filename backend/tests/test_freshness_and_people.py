import uuid
from datetime import datetime

import pytest
from httpx import AsyncClient
from sqlmodel.ext.asyncio.session import AsyncSession

from app.models.connection import Connection, ConnectionLabel
from app.models.entity import Entity, EntityType
from app.services.freshness import (
    compute_entity_relevance_score,
    compute_provenance_multiplier,
    evaluate_connection_freshness,
)


def test_freshness_policy_weights_recent_event_heavier_than_old_event() -> None:
    now = datetime(2026, 12, 28, 12, 0, 0)
    person = Entity(id=uuid.uuid4(), type=EntityType.person, name="Leader")
    today_ev = Entity(
        id=uuid.uuid4(),
        type=EntityType.event,
        name="Today Summit",
        occurred_at=datetime(2026, 12, 28, 11, 0, 0),
    )
    yesterday_ev = Entity(
        id=uuid.uuid4(),
        type=EntityType.event,
        name="Yesterday Summit",
        occurred_at=datetime(2026, 12, 27, 12, 0, 0),
    )
    old_ev = Entity(
        id=uuid.uuid4(),
        type=EntityType.event,
        name="1945 Summit",
        occurred_at=datetime(1945, 2, 4),
        ended_at=datetime(1945, 2, 11),
    )
    c_today = Connection(
        source_id=person.id, target_id=today_ev.id, label=ConnectionLabel.ATTENDED
    )
    c_yesterday = Connection(
        source_id=person.id, target_id=yesterday_ev.id, label=ConnectionLabel.ATTENDED
    )
    c_old = Connection(
        source_id=person.id, target_id=old_ev.id, label=ConnectionLabel.ATTENDED
    )

    s_today = evaluate_connection_freshness(person, c_today, today_ev, now=now)
    s_yesterday = evaluate_connection_freshness(
        person, c_yesterday, yesterday_ev, now=now
    )
    s_old = evaluate_connection_freshness(person, c_old, old_ev, now=now)

    # Dual-horizon curve (18h fast + 168h weekly) with neutral reliability prior (0.822):
    # 1h ~ 0.79, 24h ~ 0.44, 1945 ~ 0.03
    assert s_today.freshness > 0.75
    assert 0.35 < s_yesterday.freshness < 0.55
    assert s_old.freshness <= 0.05
    assert s_today.weight > s_yesterday.weight * 1.5
    assert s_today.weight > s_old.weight * 15


def test_dual_horizon_preserves_weekly_summits_and_fixes_unrated_domain_prior() -> None:
    now = datetime(2026, 12, 29, 12, 0, 0)
    person = Entity(id=uuid.uuid4(), type=EntityType.person, name="Donald Tusk")
    three_day_ev = Entity(
        id=uuid.uuid4(),
        type=EntityType.event,
        name="EU Council Summit",
        occurred_at=datetime(2026, 12, 26, 12, 0, 0),
    )
    conn = Connection(
        source_id=person.id, target_id=three_day_ev.id, label=ConnectionLabel.ATTENDED
    )

    # 3-day-old summit stays well above the 0.18 weekly preview threshold
    s_rated = evaluate_connection_freshness(
        person, conn, three_day_ev, now=now, source_count=2, avg_reliability=0.84
    )
    s_unrated = evaluate_connection_freshness(
        person, conn, three_day_ev, now=now, source_count=2, avg_reliability=None
    )
    s_tabloid = evaluate_connection_freshness(
        person, conn, three_day_ev, now=now, source_count=2, avg_reliability=0.35
    )

    assert s_rated.freshness > 0.25
    # Rated mainstream newsroom (0.84) MUST outscore unrated blog (None -> 0.62 prior) > tabloid (0.35)
    assert s_rated.freshness > s_unrated.freshness > s_tabloid.freshness
    assert s_rated.weight > s_unrated.weight > s_tabloid.weight


def test_post_mortem_fictional_and_structural_saturation_prevent_ranking_distortion() -> (
    None
):
    now = datetime(2026, 12, 29, 12, 0, 0)
    living = Entity(id=uuid.uuid4(), type=EntityType.person, name="Living Leader")
    deceased = Entity(
        id=uuid.uuid4(),
        type=EntityType.person,
        name="Historical Figure",
        ended_at=datetime(2016, 11, 25),
    )
    modern_ev = Entity(
        id=uuid.uuid4(),
        type=EntityType.event,
        name="2026 Diplomatic News",
        occurred_at=datetime(2026, 12, 29, 10, 0, 0),
    )
    c_living = Connection(
        source_id=living.id, target_id=modern_ev.id, label=ConnectionLabel.ATTENDED
    )
    c_deceased = Connection(
        source_id=deceased.id, target_id=modern_ev.id, label=ConnectionLabel.ATTENDED
    )
    s_living = evaluate_connection_freshness(living, c_living, modern_ev, now=now)
    s_deceased = evaluate_connection_freshness(deceased, c_deceased, modern_ev, now=now)
    assert s_deceased.weight < s_living.weight * 0.30

    # Backbench MP with 8 ongoing committees (structural_w ~ 2.4) MUST score far below
    # an active minister with 5 recent events (event_w ~ 6.5)
    backbench_score = compute_entity_relevance_score(
        event_weight_sum=0.25,
        mention_weight_sum=0.0,
        structural_weight_sum=2.5,
    )
    minister_score = compute_entity_relevance_score(
        event_weight_sum=6.5,
        mention_weight_sum=4.0,
        structural_weight_sum=0.5,
        weight_24h=3.0,
        weight_14d=5.0,
    )
    assert backbench_score < 2.5
    assert minister_score > backbench_score * 4

    # Trending burst velocity boosts an entity spiking today vs steady stale baseline
    steady = compute_entity_relevance_score(
        event_weight_sum=12.0,
        mention_weight_sum=6.0,
        structural_weight_sum=1.0,
        weight_24h=0.0,
        weight_14d=12.0,
    )
    spiking = compute_entity_relevance_score(
        event_weight_sum=12.0,
        mention_weight_sum=6.0,
        structural_weight_sum=1.0,
        weight_24h=8.0,
        weight_14d=12.0,
    )
    assert spiking > steady * 1.15

    # Fictional dampener lowers default public-affairs ranking cleanly
    fictional = compute_entity_relevance_score(
        event_weight_sum=12.0,
        mention_weight_sum=6.0,
        structural_weight_sum=1.0,
        is_fictional=True,
    )
    assert fictional == pytest.approx(steady * 0.35, rel=1e-3)

    # Distinct-outlet & multi-country reach boost outperforms single-domain syndication
    syndicated = compute_provenance_multiplier(
        10, avg_reliability=0.85, distinct_outlets=1, distinct_countries=1
    )
    diverse = compute_provenance_multiplier(
        10,
        avg_reliability=0.85,
        distinct_outlets=6,
        spectrum_buckets=3,
        distinct_countries=3,
    )
    assert diverse > syndicated * 1.25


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
    assert s_ongoing.freshness == pytest.approx(0.42, rel=1e-3)
    assert s_ended.is_ongoing is False
    assert s_ongoing.weight > s_ended.weight * 3


@pytest.mark.asyncio
async def test_persons_sorted_by_weighted_relevance_and_include_connections(
    client: AsyncClient,
    db_session: AsyncSession,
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

    # Run offline weight batch job (connections enqueue dirty work instead of blocking writes)
    from app.batch_jobs import run_batch_job

    wr = await run_batch_job(db_session, "refresh_weights")
    assert wr["links_processed"] >= 1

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
) -> None:
    from datetime import UTC, timedelta

    now = datetime.now(UTC).replace(tzinfo=None)
    p_active = (await client.post("/api/persons", json={"name": "Very Active"})).json()
    p_rare = (
        await client.post("/api/persons", json={"name": "Historical Only"})
    ).json()
    org = (await client.post("/api/organizations", json={"name": "Some Org"})).json()

    # Active person: 12 fresh events today + 1 org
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
    await client.post(
        "/api/connections",
        json={
            "source_id": p_active["id"],
            "target_id": org["id"],
            "label": "MEMBER_OF",
        },
    )

    # Historical person: 5 old events from 1945 -> should only get 2 shown dynamically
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

    resp = await client.get(
        "/api/persons?sort=relevance&include_connections=true"
        "&connection_entity_type=event&dynamic_connections=true&max_connections_per_entity=10"
    )
    assert resp.status_code == 200
    by_id = {p["id"]: p for p in resp.json()["items"]}

    active_conns = by_id[p_active["id"]]["top_connections"]
    rare_conns = by_id[p_rare["id"]]["top_connections"]

    assert len(active_conns) == 10
    assert all(c["counterpart_type"] == "event" for c in active_conns)
    assert len(rare_conns) == 2
    assert all(c["counterpart_type"] == "event" for c in rare_conns)
