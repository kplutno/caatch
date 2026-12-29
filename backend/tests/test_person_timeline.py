"""Unit tests for SQL-pushed Person Historical Timeline API (`daily`, `weekly`, `monthly` + infinite scroll)."""

from datetime import datetime

import pytest
from httpx import AsyncClient
from sqlmodel.ext.asyncio.session import AsyncSession

from app.models.connection import Connection, ConnectionLabel
from app.models.entity import Entity, EntityType


@pytest.mark.asyncio
async def test_person_timeline_granularity_top_biggest_and_infinite_scroll(
    client: AsyncClient,
    db_session: AsyncSession,
) -> None:
    person = Entity(type=EntityType.person, name="Donald Tusk", country_code="PL")
    # Active Storyline in Dec 2026 (major, 12 subevents) + 1 child sub-event (must NOT double-count!)
    ev_story = Entity(
        type=EntityType.event,
        name="EU Security Summit in Warsaw",
        description="European leaders met in Warsaw to coordinate eastern flank air defense.",
        country_code="PL",
        country_name="Poland",
        occurred_at=datetime(2026, 12, 20, 10, 0),
        is_parent_event=True,
        event_size="major",
        event_scope="international",
        subevent_count=12,
        connection_count=20,
        relevance_score=9.2,
    )
    ev_zombie = Entity(
        type=EntityType.event,
        name="Empty Zombie Storyline",
        occurred_at=datetime(2026, 12, 22, 10, 0),
        is_parent_event=True,
        subevent_count=0,
    )
    # 3 historical events in May 2015 (same month, different days/weeks)
    ev_2015_big = Entity(
        type=EntityType.event,
        name="2015 Polish Presidential Election Runoff",
        description="Andrzej Duda defeated Bronisław Komorowski in the presidential runoff.",
        country_code="PL",
        occurred_at=datetime(2015, 5, 24, 12, 0),
        event_size="major",
        connection_count=15,
        relevance_score=8.5,
    )
    ev_2015_med = Entity(
        type=EntityType.event,
        name="EU Eastern Partnership Summit in Riga",
        description="European Council President Donald Tusk chaired the Riga summit.",
        country_code="LV",
        occurred_at=datetime(2015, 5, 21, 12, 0),
        event_size="medium",
        connection_count=6,
        relevance_score=5.0,
    )
    ev_2015_small = Entity(
        type=EntityType.event,
        name="Routine May Briefing",
        country_code="PL",
        occurred_at=datetime(2015, 5, 5, 12, 0),
        event_size="minor",
        connection_count=1,
        relevance_score=0.5,
    )
    # Older historical event in April 2010
    ev_2010 = Entity(
        type=EntityType.event,
        name="Smolensk Air Disaster Commemoration",
        description="National mourning in Poland following the Smolensk crash.",
        country_code="PL",
        occurred_at=datetime(2010, 4, 10, 8, 41),
        event_size="major",
        connection_count=30,
        relevance_score=9.5,
    )
    db_session.add_all(
        [person, ev_story, ev_zombie, ev_2015_big, ev_2015_med, ev_2015_small, ev_2010]
    )
    await db_session.flush()

    ev_child = Entity(
        type=EntityType.event,
        name="Child leaf subevent under EU Security Summit",
        occurred_at=datetime(2026, 12, 20, 11, 0),
        parent_event_id=ev_story.id,
        connection_count=2,
    )
    db_session.add(ev_child)
    await db_session.flush()

    for ev in (
        ev_story,
        ev_child,
        ev_zombie,
        ev_2015_big,
        ev_2015_med,
        ev_2015_small,
        ev_2010,
    ):
        db_session.add(
            Connection(
                source_id=person.id,
                target_id=ev.id,
                label=ConnectionLabel.ATTENDED,
                weight=0.9,
            )
        )
    await db_session.commit()

    # 1. Monthly timeline with limit=2 and max_per_bucket=2 (infinite scroll page 1)
    r1 = await client.get(
        f"/api/persons/{person.id}/timeline?granularity=monthly&max_per_bucket=2&limit=2"
    )
    assert r1.status_code == 200
    d1 = r1.json()
    assert d1["granularity"] == "monthly"
    assert d1["total_buckets"] == 3
    assert d1["has_more"] is True
    assert len(d1["buckets"]) == 2
    assert d1["buckets"][0]["bucket_start"] == "2026-12-01"
    assert d1["buckets"][0]["bucket_label"] == "December 2026"
    # Zombie storyline and child sub-event are excluded!
    assert [e["name"] for e in d1["buckets"][0]["events"]] == [
        "EU Security Summit in Warsaw"
    ]
    # May 2015 keeps only top 2 biggest events (out of 3)
    assert d1["buckets"][1]["bucket_start"] == "2015-05-01"
    assert d1["buckets"][1]["total_events_in_bucket"] == 3
    assert [e["name"] for e in d1["buckets"][1]["events"]] == [
        "2015 Polish Presidential Election Runoff",
        "EU Eastern Partnership Summit in Riga",
    ]
    assert d1["next_before"] == "2015-05-01"

    # 2. Infinite scroll page 2 using `before=next_before` returns April 2010 and ends cleanly
    r2 = await client.get(
        f"/api/persons/{person.id}/timeline?granularity=monthly&limit=2&before={d1['next_before']}"
    )
    assert r2.status_code == 200
    d2 = r2.json()
    assert d2["has_more"] is False
    assert d2["next_before"] is None
    assert len(d2["buckets"]) == 1
    assert d2["buckets"][0]["bucket_start"] == "2010-04-01"
    assert (
        d2["buckets"][0]["events"][0]["name"] == "Smolensk Air Disaster Commemoration"
    )

    # 3. Weekly granularity splits May 5 and May 21/24 into distinct week buckets
    rw = await client.get(
        f"/api/persons/{person.id}/timeline?granularity=weekly&limit=10"
    )
    assert rw.status_code == 200
    dw = rw.json()
    assert dw["total_buckets"] == 4
    assert any(b["bucket_start"] == "2015-05-18" for b in dw["buckets"])

    # 4. Daily granularity puts each date in its own bucket
    rd = await client.get(
        f"/api/persons/{person.id}/timeline?granularity=daily&limit=10"
    )
    assert rd.status_code == 200
    dd = rd.json()
    assert dd["total_buckets"] == 5
    assert dd["buckets"][0]["bucket_start"] == "2026-12-20"
