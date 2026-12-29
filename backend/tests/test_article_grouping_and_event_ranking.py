"""Tests for cross-page syndicated article grouping and smart person-event MMR sorting."""

import uuid
from datetime import UTC, datetime, timedelta

import pytest
from httpx import AsyncClient

from app.models.entity import EntityType
from app.models.person import WeightedConnectionRead
from app.services.article_grouping import (
    canonicalize_article_url,
    group_article_mentions,
    normalize_article_headline,
)
from app.services.event_ranking import (
    compute_person_event_utility,
    rank_person_events_smart,
)


def _make_mention(
    title: str,
    *,
    publisher: str,
    url: str,
    published_at: datetime,
    weight: float = 1.0,
    freshness: float = 0.9,
) -> WeightedConnectionRead:
    return WeightedConnectionRead(
        id=uuid.uuid4(),
        label="MENTIONS",
        counterpart_id=uuid.uuid4(),
        counterpart_name=title,
        counterpart_type=EntityType.publication,
        counterpart_publisher=publisher,
        counterpart_url=url,
        counterpart_published_at=published_at,
        effective_at=published_at,
        freshness=freshness,
        weight=weight,
    )


def _make_event_conn(
    title: str,
    *,
    occurred_at: datetime,
    freshness: float,
    weight: float,
    label: str = "ATTENDED",
) -> WeightedConnectionRead:
    return WeightedConnectionRead(
        id=uuid.uuid4(),
        label=label,
        counterpart_id=uuid.uuid4(),
        counterpart_name=title,
        counterpart_type=EntityType.event,
        counterpart_occurred_at=occurred_at,
        effective_at=occurred_at,
        freshness=freshness,
        weight=weight,
    )


def test_cross_page_syndicated_articles_fold_into_single_canonical_entry() -> None:
    now = datetime(2026, 12, 29, 10, 0, 0)
    assert (
        canonicalize_article_url(
            "https://www.onet.pl/wiadomosci/tusk-defense?utm_source=rss&fbclid=123"
        )
        == "onet.pl/wiadomosci/tusk-defense"
    )
    assert (
        normalize_article_headline(
            "PILNE: Tusk zapowiada nowy pakiet obronny dla Europy - Onet Wiadomości"
        )
        == "tusk zapowiada nowy pakiet obronny dla europy"
    )

    # Same wire story republished across 3 different portals with affixes/tracking
    m_reuters = _make_mention(
        "Tusk zapowiada nowy pakiet obronny dla Europy | Reuters",
        publisher="Reuters",
        url="https://reuters.com/world/tusk-defense-package",
        published_at=now,
        weight=1.4,
    )
    m_onet = _make_mention(
        "PILNE: Tusk zapowiada nowy pakiet obronny dla Europy - Onet Wiadomości",
        publisher="Onet",
        url="https://onet.pl/wiadomosci/tusk-defense-package?utm_source=feed",
        published_at=now + timedelta(minutes=12),
        weight=1.0,
    )
    m_wp = _make_mention(
        "Tusk zapowiada nowy pakiet obronny dla Europy",
        publisher="Wirtualna Polska",
        url="https://wiadomosci.wp.pl/tusk-defense-package",
        published_at=now + timedelta(minutes=25),
        weight=0.95,
    )
    # Genuinely different article about the same event
    m_distinct = _make_mention(
        "Opposition criticizes defense budget timeline during Warsaw debate",
        publisher="TVN24",
        url="https://tvn24.pl/polska/opposition-defense-debate",
        published_at=now + timedelta(hours=1),
        weight=1.1,
    )

    grouped = group_article_mentions([m_onet, m_reuters, m_wp, m_distinct])
    assert len(grouped) == 2

    canonical = grouped[0]
    assert canonical.counterpart_publisher == "Reuters"
    assert canonical.article_copies_count == 3
    assert {c.publisher for c in canonical.also_published_on} == {
        "Onet",
        "Wirtualna Polska",
    }

    second = grouped[1]
    assert second.counterpart_publisher == "TVN24"
    assert second.article_copies_count == 1
    assert second.also_published_on == []


def test_smart_person_event_ranking_balances_recency_impact_and_mmr_diversity() -> None:
    now = datetime(2026, 12, 29, 10, 0, 0)

    # 1. Fresh + strongly corroborated summit (should lead)
    e_major_today = _make_event_conn(
        "EU Defense Council Summit in Warsaw with NATO allies",
        occurred_at=now - timedelta(hours=4),
        freshness=0.90,
        weight=5.0,
    )
    # 2. Near-duplicate record of the EXACT same Warsaw summit on the same day
    e_major_dup = _make_event_conn(
        "EU Defense Council Summit in Warsaw with NATO partners",
        occurred_at=now - timedelta(hours=3),
        freshness=0.92,
        weight=4.8,
    )
    # 3. Distinct corroborated event from yesterday (should rank #2 ahead of the near-duplicate!)
    e_distinct_yesterday = _make_event_conn(
        "Parliament passes energy infrastructure bill in Sejm session",
        occurred_at=now - timedelta(hours=20),
        freshness=0.72,
        weight=3.8,
    )
    # 4. Tiny single-outlet stub from 1 hour ago (should rank below major verified stories)
    e_tiny_stub = _make_event_conn(
        "Brief comment",
        occurred_at=now - timedelta(hours=1),
        freshness=0.96,
        weight=0.3,
        label="MENTIONS",
    )

    assert compute_person_event_utility(e_major_today) > compute_person_event_utility(
        e_tiny_stub
    )

    ranked = rank_person_events_smart(
        [e_tiny_stub, e_major_dup, e_distinct_yesterday, e_major_today],
        sort_mode="smart",
    )
    assert ranked[0].id in {e_major_today.id, e_major_dup.id}
    # MMR diversity promotes the distinct Sejm energy bill above the near-duplicate summit copy
    assert ranked[1].id == e_distinct_yesterday.id

    recent = rank_person_events_smart(
        [e_major_today, e_distinct_yesterday, e_tiny_stub], sort_mode="recent"
    )
    assert recent[0].id == e_tiny_stub.id

    impact = rank_person_events_smart(
        [e_tiny_stub, e_distinct_yesterday, e_major_today], sort_mode="impact"
    )
    assert impact[0].id == e_major_today.id


@pytest.mark.asyncio
async def test_api_event_publications_grouping_and_person_event_sort_modes(
    client: AsyncClient,
) -> None:
    now = datetime.now(UTC).replace(tzinfo=None)
    person = (
        await client.post(
            "/api/persons",
            json={"name": "Donald Tusk", "country_code": "PL"},
        )
    ).json()
    ev_new = (
        await client.post(
            "/api/events",
            json={
                "name": "Warsaw European Security Summit 2026",
                "occurred_at": (now - timedelta(hours=2)).isoformat(),
                "country_code": "PL",
            },
        )
    ).json()
    ev_old = (
        await client.post(
            "/api/events",
            json={
                "name": "Brussels Budget Talks 2025",
                "occurred_at": (now - timedelta(days=20)).isoformat(),
                "country_code": "BE",
            },
        )
    ).json()

    await client.post(
        "/api/connections",
        json={
            "source_id": person["id"],
            "target_id": ev_new["id"],
            "label": "ATTENDED",
        },
    )
    await client.post(
        "/api/connections",
        json={
            "source_id": person["id"],
            "target_id": ev_old["id"],
            "label": "ATTENDED",
        },
    )

    # Create two identical wire articles on different news pages linked to ev_new
    p1 = (
        await client.post(
            "/api/publications",
            json={
                "name": "EU leaders adopt security declaration in Warsaw - Onet",
                "publisher": "Onet",
                "url": "https://onet.pl/eu-security-warsaw",
                "published_at": now.isoformat(),
                "country_code": "PL",
            },
        )
    ).json()
    p2 = (
        await client.post(
            "/api/publications",
            json={
                "name": "PILNE: EU leaders adopt security declaration in Warsaw | PAP",
                "publisher": "PAP",
                "url": "https://pap.pl/eu-security-warsaw",
                "published_at": (now - timedelta(minutes=5)).isoformat(),
                "country_code": "PL",
            },
        )
    ).json()
    await client.post(
        "/api/connections",
        json={"source_id": p1["id"], "target_id": ev_new["id"], "label": "MENTIONS"},
    )
    await client.post(
        "/api/connections",
        json={"source_id": p2["id"], "target_id": ev_new["id"], "label": "MENTIONS"},
    )

    # Grouped by default: 2 syndicated copies collapse into 1 canonical entry with also_published_on
    grouped_resp = await client.get(f"/api/events/{ev_new['id']}/publications")
    assert grouped_resp.status_code == 200
    gdata = grouped_resp.json()
    assert gdata["total"] == 1
    assert len(gdata["items"]) == 1
    assert gdata["items"][0]["article_copies_count"] == 2
    assert len(gdata["items"][0]["also_published_on"]) == 1

    # Opting out shows raw ungrouped mentions
    raw_resp = await client.get(
        f"/api/events/{ev_new['id']}/publications",
        params={"group_duplicates": "false"},
    )
    assert raw_resp.status_code == 200
    assert raw_resp.json()["total"] == 2

    # Person events endpoint supports smart, recent, and impact sort modes
    for mode in ("smart", "recent", "impact"):
        ev_resp = await client.get(
            f"/api/persons/{person['id']}/connections",
            params={"entity_type": "event", "sort": mode},
        )
        assert ev_resp.status_code == 200
        assert ev_resp.json()["total"] == 2
        assert ev_resp.json()["items"][0]["counterpart_id"] == ev_new["id"]
