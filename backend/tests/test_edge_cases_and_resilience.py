"""High-signal behavioral tests for thin-API search, DB retries, projections & dirty queue."""

import json
import uuid
from datetime import UTC, datetime, timedelta

import pytest
from httpx import AsyncClient
from sqlalchemy.exc import OperationalError
from sqlmodel import select
from sqlmodel.ext.asyncio.session import AsyncSession

from app.models.projections import (
    DirtyWorkQueue,
    EventMentionProjection,
    PersonFeedProjection,
)
from app.services.db_resilience import is_retryable_db_error, run_with_db_retry


@pytest.mark.asyncio
async def test_db_retry_propagates_non_retryable_errors_immediately(
    db_session: AsyncSession,
) -> None:
    calls = 0

    async def _fail_hard() -> str:
        nonlocal calls
        calls += 1
        raise OperationalError("SYNTAX ERROR", {}, Exception("syntax error near x"))

    assert not is_retryable_db_error(ValueError("not db"))
    with pytest.raises(OperationalError):
        await run_with_db_retry(db_session, _fail_hard, max_attempts=3)
    assert calls == 1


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

    empty_page = await client.get(
        "/api/persons",
        params={"search": "ski", "sort": "relevance", "page": 5, "page_size": 10},
    )
    assert empty_page.status_code == 200
    assert empty_page.json()["items"] == []
    assert empty_page.json()["total"] == 2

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

    ev_pubs = await client.get(f"/api/events/{event['id']}/publications")
    assert ev_pubs.status_code == 200
    ev_data = ev_pubs.json()
    assert ev_data["total"] == 1
    assert ev_data["items"][0]["article_copies_count"] == 2
    assert ev_data["items"][0]["also_published_on"][0]["publisher"] == "Onet"
