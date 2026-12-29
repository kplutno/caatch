"""High-signal behavioral tests closing real edge-case coverage gaps across backend services."""

import uuid
from datetime import UTC, datetime, timedelta

import pytest
from httpx import AsyncClient
from sqlalchemy.exc import OperationalError
from sqlmodel.ext.asyncio.session import AsyncSession

from app.models.entity import EntityType
from app.models.person import WeightedConnectionRead
from app.models.source import SourceReference
from app.services.article_grouping import group_article_mentions
from app.services.db_resilience import is_retryable_db_error, run_with_db_retry
from app.services.publication_engine import promote_sources_to_publications


def _mention(
    title: str,
    *,
    url: str | None,
    published_at: datetime,
    publisher: str | None = None,
    weight: float = 1.0,
    sources: list[SourceReference] | None = None,
) -> WeightedConnectionRead:
    from app.models.source import SourceReferenceRead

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
        freshness=0.88,
        weight=weight,
        sources=[SourceReferenceRead.model_validate(s) for s in (sources or [])],
    )


def test_article_grouping_near_duplicate_headlines_time_window_and_domain_fallback() -> (
    None
):
    now = datetime(2026, 12, 29, 12, 0, 0)
    src_a = SourceReference(
        id=uuid.uuid4(),
        target_type="publication",
        target_id=uuid.uuid4(),
        source_name="rss_feed",
        external_id="a1",
        url="https://m.reuters.com/world/europe/warsaw-defense-pact",
        title="Reuters: Warsaw defense pact",
        fetched_at=now,
    )
    src_b = SourceReference(
        id=uuid.uuid4(),
        target_type="publication",
        target_id=uuid.uuid4(),
        source_name="rss_feed",
        external_id="b1",
        url="https://www.onet.pl/wiadomosci/warsaw-defense-pact-signed",
        title="Onet: Warsaw defense pact",
        fetched_at=now,
    )

    # Near-duplicate headlines (1 extra word) within 48h, publisher missing -> falls back to domain
    m1 = _mention(
        "European leaders sign Warsaw defense pact during NATO security summit",
        url="https://m.reuters.com/world/europe/warsaw-defense-pact",
        published_at=now,
        publisher=None,
        weight=1.3,
        sources=[src_a],
    )
    m2 = _mention(
        "European leaders formally sign Warsaw defense pact during NATO security summit",
        url="https://www.onet.pl/wiadomosci/warsaw-defense-pact-signed",
        published_at=now + timedelta(hours=3),
        publisher=None,
        weight=1.0,
        sources=[src_b],
    )
    # Same headline 10 days later MUST NOT be grouped together (exceeds 48h window)
    m_old = _mention(
        "European leaders formally sign Warsaw defense pact during NATO security summit",
        url="https://www.lemonde.fr/international/warsaw-defense-pact-recap",
        published_at=now - timedelta(days=10),
        publisher="Le Monde",
        weight=0.7,
    )

    grouped = group_article_mentions([m1, m2, m_old])
    assert len(grouped) == 2
    assert grouped[0].article_copies_count == 2
    assert grouped[0].also_published_on[0].publisher == "onet.pl"
    # Distinct source references merged onto canonical entry
    assert len(grouped[0].sources) == 2
    assert grouped[1].counterpart_publisher == "Le Monde"


@pytest.mark.asyncio
async def test_db_retry_recovers_from_cockroach_serialization_conflict_and_exhausts(
    db_session: AsyncSession,
) -> None:
    class _PgCodeErr(Exception):
        pgcode = "40001"

    retryable_exc = OperationalError("SELECT 1", {}, _PgCodeErr("restart transaction"))
    assert is_retryable_db_error(retryable_exc) is True
    assert is_retryable_db_error(ValueError("bad input")) is False

    attempts = {"n": 0}

    async def _flaky() -> str:
        attempts["n"] += 1
        if attempts["n"] < 3:
            raise retryable_exc
        return "recovered"

    result = await run_with_db_retry(
        db_session, _flaky, max_attempts=4, base_delay_seconds=0.001
    )
    assert result == "recovered"
    assert attempts["n"] == 3

    # Non-retryable error propagates immediately without retry
    non_retry_attempts = {"n": 0}

    async def _fatal() -> str:
        non_retry_attempts["n"] += 1
        raise ValueError("schema bug")

    with pytest.raises(ValueError, match="schema bug"):
        await run_with_db_retry(
            db_session, _fatal, max_attempts=3, base_delay_seconds=0.001
        )
    assert non_retry_attempts["n"] == 1


@pytest.mark.asyncio
async def test_promote_sources_to_publications_skips_invalid_urls_and_is_idempotent(
    client: AsyncClient,
    db_session: AsyncSession,
) -> None:
    now = datetime.now(UTC).replace(tzinfo=None)
    ev = (
        await client.post(
            "/api/events",
            json={
                "name": "Baltic Energy Forum",
                "occurred_at": now.isoformat(),
                "country_code": "PL",
            },
        )
    ).json()
    ev_id = uuid.UUID(ev["id"])

    db_session.add(
        SourceReference(
            target_type="event",
            target_id=ev_id,
            source_name="rss_feed",
            external_id="valid-1",
            url="https://www.onet.pl/biznes/baltic-energy-forum?utm_source=rss",
            title="Onet: Baltic Energy Forum begins",
            published_at=now,
            fetched_at=now,
        )
    )
    db_session.add(
        SourceReference(
            target_type="event",
            target_id=ev_id,
            source_name="rss_feed",
            external_id="bad-url",
            url="not-a-valid-url",
            title="Invalid",
            fetched_at=now,
        )
    )
    db_session.add(
        SourceReference(
            target_type="event",
            target_id=ev_id,
            source_name="wikipedia",
            external_id="wiki-1",
            url="https://en.wikipedia.org/wiki/Baltic_Sea",
            title="Wikipedia: Baltic Sea",
            fetched_at=now,
        )
    )
    await db_session.commit()

    first = await promote_sources_to_publications(db_session, limit=50)
    assert first.publications_created == 1
    assert first.mentions_created == 1

    # Re-running is strictly idempotent
    second = await promote_sources_to_publications(db_session, limit=50)
    assert second.publications_created == 0
    assert second.mentions_created == 0


@pytest.mark.asyncio
async def test_trigram_search_cte_across_sort_modes_and_out_of_range_page(
    client: AsyncClient,
) -> None:
    now = datetime.now(UTC).replace(tzinfo=None)
    for idx, (name, cc) in enumerate(
        [
            ("Radosław Sikorski", "PL"),
            ("Rafał Trzaskowski", "PL"),
            ("Emmanuel Macron", "FR"),
        ]
    ):
        await client.post(
            "/api/persons",
            json={
                "name": name,
                "country_code": cc,
                "occurred_at": (now - timedelta(days=idx)).isoformat(),
            },
        )

    for sort_mode in ("name", "freshness", "relevance"):
        resp = await client.get(
            "/api/persons",
            params={"search": "ski", "sort": sort_mode, "page": 1, "page_size": 10},
        )
        assert resp.status_code == 200
        body = resp.json()
        assert body["total"] == 2
        assert len(body["items"]) == 2

    # Page beyond available results returns empty items with accurate total
    empty_page = await client.get(
        "/api/persons",
        params={"search": "ski", "sort": "relevance", "page": 5, "page_size": 10},
    )
    assert empty_page.status_code == 200
    assert empty_page.json()["items"] == []
    assert empty_page.json()["total"] == 2

    # Short (<3 char) search path still works accurately
    short_resp = await client.get(
        "/api/persons",
        params={"search": "Ma", "sort": "relevance", "page": 1, "page_size": 10},
    )
    assert short_resp.status_code == 200
    assert short_resp.json()["total"] == 1


@pytest.mark.asyncio
async def test_precomputed_projections_and_dirty_queue_decouple_sync_api(
    client: AsyncClient,
    db_session: AsyncSession,
) -> None:
    import json

    from sqlmodel import select

    from app.models.projections import (
        DirtyWorkQueue,
        EventMentionProjection,
        PersonFeedProjection,
    )

    now = datetime.now(UTC).replace(tzinfo=None)
    person = (
        await client.post(
            "/api/persons",
            json={"name": "Donald Tusk", "country_code": "PL"},
        )
    ).json()
    event = (
        await client.post(
            "/api/events",
            json={
                "name": "Precomputed Warsaw Summit",
                "occurred_at": now.isoformat(),
                "country_code": "PL",
            },
        )
    ).json()
    pub = (
        await client.post(
            "/api/publications",
            json={
                "name": "Precomputed Article",
                "publisher": "Reuters",
                "url": "https://reuters.com/precomputed-warsaw",
                "published_at": now.isoformat(),
                "country_code": "PL",
            },
        )
    ).json()

    # POST /api/publications enqueued dirty work without running sync clustering
    pending_queue = list((await db_session.exec(select(DirtyWorkQueue))).all())
    assert any(
        q.reason == "publication_created" and str(q.entity_id) == pub["id"]
        for q in pending_queue
    )

    # Seed precomputed PersonFeedProjection & EventMentionProjection (as ingestion worker writes)
    pid = uuid.UUID(person["id"])
    eid = uuid.UUID(event["id"])
    pub_id = uuid.UUID(pub["id"])
    fake_conn_id = uuid.uuid4()

    db_session.add(
        PersonFeedProjection(
            person_id=pid,
            top_events_json=json.dumps(
                [
                    {
                        "id": str(fake_conn_id),
                        "label": "ATTENDED",
                        "counterpart_id": str(eid),
                        "counterpart_name": "Precomputed Warsaw Summit",
                        "counterpart_type": "event",
                        "freshness": 0.95,
                        "weight": 2.5,
                        "is_ongoing": False,
                        "sources": [],
                        "also_published_on": [],
                        "article_copies_count": 1,
                    }
                ]
            ),
            connection_breakdown_json=json.dumps({"event": 1}),
            event_count=1,
            updated_at=now,
        )
    )
    db_session.add(
        EventMentionProjection(
            event_id=eid,
            group_rank=0,
            canonical_connection_id=fake_conn_id,
            canonical_publication_id=pub_id,
            article_copies_count=2,
            payload_json=json.dumps(
                {
                    "id": str(fake_conn_id),
                    "label": "MENTIONS",
                    "counterpart_id": str(pub_id),
                    "counterpart_name": "Precomputed Article",
                    "counterpart_type": "publication",
                    "counterpart_publisher": "Reuters",
                    "counterpart_url": "https://reuters.com/precomputed-warsaw",
                    "freshness": 0.95,
                    "weight": 1.4,
                    "is_ongoing": False,
                    "sources": [],
                    "also_published_on": [
                        {
                            "publication_id": str(uuid.uuid4()),
                            "title": "Precomputed Article - Onet",
                            "publisher": "Onet",
                            "url": "https://onet.pl/precomputed-warsaw",
                            "published_at": now.isoformat(),
                        }
                    ],
                    "article_copies_count": 2,
                }
            ),
            updated_at=now,
        )
    )
    await db_session.commit()

    # Main People feed serves precomputed PersonFeedProjection directly (0 connection rows needed!)
    feed_resp = await client.get(
        "/api/persons",
        params={
            "sort": "relevance",
            "include_connections": "true",
            "connection_entity_type": "event",
            "dynamic_connections": "true",
        },
    )
    assert feed_resp.status_code == 200
    tusk_row = feed_resp.json()["items"][0]
    assert len(tusk_row["top_connections"]) == 1
    assert (
        tusk_row["top_connections"][0]["counterpart_name"]
        == "Precomputed Warsaw Summit"
    )

    # Event mentions endpoint serves precomputed EventMentionProjection directly!
    ev_pubs = await client.get(f"/api/events/{event['id']}/publications")
    assert ev_pubs.status_code == 200
    ev_data = ev_pubs.json()
    assert ev_data["total"] == 1
    assert ev_data["items"][0]["article_copies_count"] == 2
    assert ev_data["items"][0]["also_published_on"][0]["publisher"] == "Onet"
