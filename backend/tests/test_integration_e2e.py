"""End-to-end thin-API test across Entity CRUD, Connections, Precomputed Similarities & Detail Pages."""

import json
import uuid
from datetime import UTC, datetime, timedelta

import pytest
from httpx import AsyncClient
from sqlmodel.ext.asyncio.session import AsyncSession

from app.models.similarity import EntitySimilarity
from app.models.source import SourceReference


@pytest.mark.asyncio
async def test_full_end_to_end_thin_api_read_and_write_integration(
    client: AsyncClient,
    db_session: AsyncSession,
) -> None:
    now = datetime.now(UTC).replace(tzinfo=None)
    event_time = now - timedelta(hours=4)
    article_written_at = now - timedelta(hours=2)
    article_updated_at = now - timedelta(hours=1)

    tusk = (
        await client.post(
            "/api/persons",
            json={
                "name": "Donald Tusk",
                "country_code": "PL",
                "external_id": "Q44761",
                "description": "Prime Minister of Poland since December 2023.",
            },
        )
    ).json()
    sikorski = (
        await client.post(
            "/api/persons",
            json={
                "name": "Radosław Sikorski",
                "country_code": "PL",
                "external_id": "Q58085",
                "description": "Polish diplomat and Minister of Foreign Affairs.",
            },
        )
    ).json()
    nato = (
        await client.post(
            "/api/organizations",
            json={"name": "NATO", "country_code": "BE", "external_id": "Q7184"},
        )
    ).json()
    summit = (
        await client.post(
            "/api/events",
            json={
                "name": "Warsaw Defense Summit 2026",
                "country_code": "PL",
                "occurred_at": event_time.isoformat(),
            },
        )
    ).json()
    pub = (
        await client.post(
            "/api/publications",
            json={
                "name": "Reuters: NATO leaders meet in Warsaw",
                "publisher": "Reuters",
                "url": "https://reuters.com/world/europe/warsaw-defense-summit",
                "published_at": article_written_at.isoformat(),
                "source_updated_at": article_updated_at.isoformat(),
                "country_code": "GB",
            },
        )
    ).json()

    for src_id, dst_id, lbl in (
        (tusk["id"], nato["id"], "MEMBER_OF"),
        (tusk["id"], summit["id"], "ATTENDED"),
        (sikorski["id"], nato["id"], "MEMBER_OF"),
        (sikorski["id"], summit["id"], "ATTENDED"),
        (pub["id"], summit["id"], "MENTIONS"),
    ):
        assert (
            await client.post(
                "/api/connections",
                json={"source_id": src_id, "target_id": dst_id, "label": lbl},
            )
        ).status_code == 200

    db_session.add(
        SourceReference(
            target_type="person",
            target_id=uuid.UUID(tusk["id"]),
            source_name="wikipedia",
            external_id="Q44761",
            url="https://en.wikipedia.org/wiki/Donald_Tusk",
            title="Donald Tusk",
            fetched_at=now,
        )
    )
    # Precomputed similarity row written by `caatch-graph-maintenance` CronJob
    db_session.add(
        EntitySimilarity(
            source_id=uuid.UUID(tusk["id"]),
            target_id=uuid.UUID(sikorski["id"]),
            score=0.84,
            graph_score=0.78,
            text_score=0.65,
            geo_score=1.0,
            shared_events=1,
            shared_orgs=1,
            shared_places=0,
            reasons_json=json.dumps(["1 shared event (Warsaw Defense Summit 2026)"]),
            updated_at=now,
        )
    )
    await db_session.commit()

    # 1. Event mentions return Publication with separated published_at / source_updated_at
    ev_pubs = (await client.get(f"/api/events/{summit['id']}/publications")).json()
    assert ev_pubs["total"] == 1
    pub_conn = ev_pubs["items"][0]
    assert pub_conn["counterpart_publisher"] == "Reuters"
    assert pub_conn["counterpart_published_at"] == article_written_at.isoformat()
    assert pub_conn["counterpart_source_updated_at"] == article_updated_at.isoformat()
    assert pub_conn["counterpart_occurred_at"] is None

    # 2. People feed with scope=POLAND, Wikipedia sources, and event connections
    feed = (
        await client.get(
            "/api/persons?sort=relevance&scope=POLAND&include_sources=true"
            "&include_connections=true&connection_entity_type=event"
            "&dynamic_connections=true&max_connections_per_entity=10"
        )
    ).json()
    assert feed["total"] == 2
    tusk_row = next(p for p in feed["items"] if p["id"] == tusk["id"])
    assert any(s["source_name"] == "wikipedia" for s in tusk_row["sources"])
    assert len(tusk_row["top_connections"]) == 1

    # 3. Precomputed Top-K similar people endpoint reads directly from entity_similarity
    sim_resp = (await client.get(f"/api/persons/{tusk['id']}/similar?limit=5")).json()
    assert len(sim_resp) == 1
    assert sim_resp[0]["id"] == sikorski["id"]
    assert sim_resp[0]["score"] == pytest.approx(0.84)
