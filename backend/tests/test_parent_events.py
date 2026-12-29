"""Tests for Parent Event API endpoints, sub-event listing, mention rollup, and feed collapsing."""

from datetime import UTC, datetime, timedelta

import pytest
from httpx import AsyncClient
from sqlmodel.ext.asyncio.session import AsyncSession

from app.models.connection import Connection, ConnectionLabel
from app.models.entity import Entity, EntityType


@pytest.mark.asyncio
async def test_parent_event_subevents_mention_rollup_and_person_collapse(
    client: AsyncClient,
    db_session: AsyncSession,
) -> None:
    session = db_session
    now = datetime.now(UTC).replace(tzinfo=None)

    person = Entity(
        type=EntityType.person,
        name="Donald Trump",
        country_code="US",
        relevance_score=50.0,
    )
    parent = Entity(
        type=EntityType.event,
        name="US Military Strikes on Cuba",
        description="Major global event grouping 10 related developments across 6 countries.",
        country_code="US",
        occurred_at=now - timedelta(hours=12),
        ended_at=now - timedelta(hours=1),
        is_parent_event=True,
        event_size="major",
        event_scope="global",
        subevent_count=2,
        relevance_score=65.0,
    )
    session.add(person)
    session.add(parent)
    await session.flush()

    sub1 = Entity(
        type=EntityType.event,
        name="World leaders condemn US strike on Cuba",
        country_code="GB",
        occurred_at=now - timedelta(hours=4),
        parent_event_id=parent.id,
        event_size="medium",
        event_scope="international",
        relevance_score=30.0,
    )
    sub2 = Entity(
        type=EntityType.event,
        name="Democrats push war powers vote after Cuba strikes",
        country_code="US",
        occurred_at=now - timedelta(hours=2),
        parent_event_id=parent.id,
        event_size="minor",
        event_scope="national",
        relevance_score=25.0,
    )
    other_ev = Entity(
        type=EntityType.event,
        name="Federal Reserve rate briefing in Washington",
        country_code="US",
        occurred_at=now - timedelta(hours=6),
        event_size="medium",
        event_scope="national",
        relevance_score=18.0,
    )
    pub1 = Entity(
        type=EntityType.publication,
        name="Global condemnation grows after Cuba strikes",
        publisher="Reuters",
        url="https://reuters.com/world/cuba-strikes-2026",
        published_at=now - timedelta(hours=3),
    )
    pub2 = Entity(
        type=EntityType.publication,
        name="Congress debates war powers after Cuba strikes",
        publisher="BBC News",
        url="https://bbc.com/news/cuba-war-powers",
        published_at=now - timedelta(hours=1),
    )
    session.add_all([sub1, sub2, other_ev, pub1, pub2])
    await session.flush()

    session.add_all(
        [
            Connection(
                source_id=sub1.id,
                target_id=parent.id,
                source_type="event",
                target_type="event",
                label=ConnectionLabel.PART_OF,
                weight=1.0,
                freshness=1.0,
            ),
            Connection(
                source_id=sub2.id,
                target_id=parent.id,
                source_type="event",
                target_type="event",
                label=ConnectionLabel.PART_OF,
                weight=1.0,
                freshness=1.0,
            ),
            Connection(
                source_id=person.id,
                target_id=parent.id,
                source_type="person",
                target_type="event",
                label=ConnectionLabel.ATTENDED,
                weight=12.0,
                freshness=0.95,
                effective_at=now - timedelta(hours=1),
                weight_updated_at=now,
            ),
            Connection(
                source_id=person.id,
                target_id=sub1.id,
                source_type="person",
                target_type="event",
                label=ConnectionLabel.ATTENDED,
                weight=5.0,
                freshness=0.90,
                effective_at=now - timedelta(hours=4),
                weight_updated_at=now,
            ),
            Connection(
                source_id=person.id,
                target_id=sub2.id,
                source_type="person",
                target_type="event",
                label=ConnectionLabel.ATTENDED,
                weight=4.5,
                freshness=0.92,
                effective_at=now - timedelta(hours=2),
                weight_updated_at=now,
            ),
            Connection(
                source_id=person.id,
                target_id=other_ev.id,
                source_type="person",
                target_type="event",
                label=ConnectionLabel.ATTENDED,
                weight=3.0,
                freshness=0.85,
                effective_at=now - timedelta(hours=6),
                weight_updated_at=now,
            ),
            Connection(
                source_id=pub1.id,
                target_id=sub1.id,
                source_type="publication",
                target_type="event",
                label=ConnectionLabel.MENTIONS,
                weight=1.5,
                freshness=0.92,
                effective_at=now - timedelta(hours=3),
            ),
            Connection(
                source_id=pub2.id,
                target_id=sub2.id,
                source_type="publication",
                target_type="event",
                label=ConnectionLabel.MENTIONS,
                weight=1.4,
                freshness=0.95,
                effective_at=now - timedelta(hours=1),
            ),
        ]
    )
    await session.commit()

    # 1. Parent Event detail returns parent metadata
    r_parent = await client.get(f"/api/events/{parent.id}")
    assert r_parent.status_code == 200
    pd = r_parent.json()
    assert pd["is_parent_event"] is True
    assert pd["event_size"] == "major"
    assert pd["event_scope"] == "global"
    assert pd["subevent_count"] == 2

    # 2. Child sub-event resolves parent_event_id and parent_event_name
    r_sub = await client.get(f"/api/events/{sub1.id}")
    assert r_sub.status_code == 200
    sd = r_sub.json()
    assert sd["parent_event_id"] == str(parent.id)
    assert sd["parent_event_name"] == "US Military Strikes on Cuba"

    # 3. GET /api/events/{parent_id}/subevents returns paginated child sub-events
    r_subs = await client.get(f"/api/events/{parent.id}/subevents")
    assert r_subs.status_code == 200
    subs_body = r_subs.json()
    assert subs_body["total"] == 2
    assert {item["id"] for item in subs_body["items"]} == {str(sub1.id), str(sub2.id)}

    # 4. GET /api/events/{parent_id}/publications rolls up publications from child sub-events
    r_pubs = await client.get(f"/api/events/{parent.id}/publications")
    assert r_pubs.status_code == 200
    pubs_body = r_pubs.json()
    assert pubs_body["total"] == 2
    assert {item["counterpart_name"] for item in pubs_body["items"]} == {
        pub1.name,
        pub2.name,
    }

    # 5. Person connections collapse child sub-events beneath their Parent Event
    r_conns = await client.get(
        f"/api/persons/{person.id}/connections?entity_type=event&sort=smart"
    )
    assert r_conns.status_code == 200
    returned_ids = [item["counterpart_id"] for item in r_conns.json()["items"]]
    assert str(parent.id) in returned_ids
    assert str(other_ev.id) in returned_ids
    assert str(sub1.id) not in returned_ids
    assert str(sub2.id) not in returned_ids

    # 6. major_only=true returns ONLY storylines and big (major/medium) events (hiding minor noise & sub-events)
    minor_ev = Entity(
        type=EntityType.event,
        name="Minor local photo-op",
        event_size="minor",
        event_scope="local",
        connection_count=1,
        occurred_at=now - timedelta(hours=2),
    )
    session.add(minor_ev)
    await session.flush()
    session.add(
        Connection(
            source_id=person.id,
            target_id=minor_ev.id,
            source_type="person",
            target_type="event",
            label=ConnectionLabel.ATTENDED,
            weight=0.5,
            freshness=0.9,
            effective_at=now - timedelta(hours=2),
            weight_updated_at=now,
        )
    )
    # Add an orphaned empty zombie Storyline (is_parent_event=True, subevent_count=0)
    empty_zombie = Entity(
        type=EntityType.event,
        name="Liveblog Ukrainekrieg",
        occurred_at=now - timedelta(hours=1),
        is_parent_event=True,
        event_size="minor",
        event_scope="national",
        subevent_count=0,
        connection_count=1,
    )
    session.add(empty_zombie)
    await session.flush()
    session.add(
        Connection(
            source_id=person.id,
            target_id=empty_zombie.id,
            source_type="person",
            target_type="event",
            label=ConnectionLabel.ATTENDED,
            weight=12.0,
            freshness=0.99,
            effective_at=now - timedelta(hours=1),
            weight_updated_at=now,
        )
    )
    await session.commit()

    r_major = await client.get(
        f"/api/persons/{person.id}/connections?entity_type=event&sort=smart&major_only=true"
    )
    assert r_major.status_code == 200
    major_ids = [item["counterpart_id"] for item in r_major.json()["items"]]
    assert str(parent.id) in major_ids
    assert str(other_ev.id) in major_ids
    assert str(minor_ev.id) not in major_ids
    assert str(sub1.id) not in major_ids
    assert str(empty_zombie.id) not in major_ids

    # 7. storylines_only=true returns ONLY active Storyline entities (excluding empty zombies & leaf events)
    r_storylines = await client.get(
        f"/api/persons/{person.id}/connections?entity_type=event&sort=smart&storylines_only=true"
    )
    assert r_storylines.status_code == 200
    storyline_ids = [item["counterpart_id"] for item in r_storylines.json()["items"]]
    assert storyline_ids == [str(parent.id)]

    # 7b. Homepage feed fallback also excludes empty zombie Storylines
    r_feed = await client.get(
        "/api/persons?include_connections=true&connection_entity_type=event"
    )
    assert r_feed.status_code == 200
    feed_event_ids = [
        c["counterpart_id"]
        for p_item in r_feed.json()["items"]
        for c in p_item.get("top_connections", [])
    ]
    assert str(empty_zombie.id) not in feed_event_ids

    # 8. Dynamic unwrap /subevents?person_id=... returns that person's sub-events for the storyline
    r_subs_person = await client.get(
        f"/api/events/{parent.id}/subevents?person_id={person.id}"
    )
    assert r_subs_person.status_code == 200
    assert r_subs_person.json()["total"] == 2
    assert {item["id"] for item in r_subs_person.json()["items"]} == {
        str(sub1.id),
        str(sub2.id),
    }
