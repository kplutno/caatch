"""Full end-to-end backend integration test exercising all pipelines and APIs together."""

import uuid
from datetime import datetime, timedelta

import httpx
import pytest
from httpx import AsyncClient
from sqlmodel.ext.asyncio.session import AsyncSession

from app.models.source import SourceReference
from app.services.enrichment_pipeline import run_description_enrichment_pipeline


@pytest.mark.asyncio
async def test_full_end_to_end_pipeline_and_api_integration(
    client: AsyncClient,
    db_session: AsyncSession,
):
    """Exercise ingest -> promote publications -> dedup -> bio enrich -> weights -> similarity -> UI APIs."""
    now = datetime.now().replace(microsecond=0)
    event_date = now - timedelta(days=3)
    article_written_at = now - timedelta(hours=10)
    article_updated_at = now - timedelta(hours=2)

    # 1. Seed realistic graph: two leaders (one with GDELT placeholder bio + duplicate),
    # a misclassified GDELT place-person, an event, a place, and an org.
    tusk = (
        await client.post(
            "/api/persons",
            json={
                "name": "Donald Tusk",
                "external_id": "Q44761",
                "country_code": "PL",
                "country_name": "Poland",
                "occurred_at": "1957-04-22T00:00:00",
                "description": "Public figure mentioned in Warsaw, Poland coverage",
            },
        )
    ).json()
    tusk_dup = (
        await client.post(
            "/api/persons",
            json={
                "name": "Donald F. Tusk",
                "external_id": "gdelt_person:donald_f_tusk",
                "country_code": "PL",
                "description": "Public figure mentioned in Brussels, Belgium coverage",
            },
        )
    ).json()
    sikorski = (
        await client.post(
            "/api/persons",
            json={
                "name": "Radoslaw Sikorski",
                "country_code": "PL",
                "country_name": "Poland",
                "occurred_at": "1963-02-23T00:00:00",
                "description": "Polish Minister of Foreign Affairs focused on NATO and European security.",
            },
        )
    ).json()
    warsaw = (
        await client.post(
            "/api/places",
            json={
                "name": "Warsaw",
                "external_id": "Q270",
                "country_code": "PL",
                "place_kind": "city",
                "latitude": 52.2297,
                "longitude": 21.0122,
            },
        )
    ).json()
    warsaw_bogus_person = (
        await client.post(
            "/api/persons",
            json={
                "name": "Warsaw",
                "external_id": "gdelt_person:warsaw",
                "country_code": "PL",
            },
        )
    ).json()
    nato = (
        await client.post(
            "/api/organizations",
            json={"name": "NATO", "external_id": "Q7184", "country_code": "BE"},
        )
    ).json()
    summit = (
        await client.post(
            "/api/events",
            json={
                "name": "Warsaw Eastern Flank Defense Summit",
                "country_code": "PL",
                "city": "Warsaw",
                "occurred_at": event_date.isoformat(),
            },
        )
    ).json()

    # Connect entities
    for src, dst, lbl in [
        (tusk["id"], summit["id"], "ATTENDED"),
        (tusk_dup["id"], nato["id"], "MEMBER_OF"),
        (sikorski["id"], summit["id"], "ATTENDED"),
        (sikorski["id"], nato["id"], "MEMBER_OF"),
        (warsaw_bogus_person["id"], summit["id"], "ATTENDED"),
    ]:
        resp = await client.post(
            "/api/connections",
            json={"source_id": src, "target_id": dst, "label": lbl},
        )
        assert resp.status_code == 200

    # Attach a GDELT news source whose article creation date & post-ingestion update are separate from event_date
    db_session.add(
        SourceReference(
            target_type="event",
            target_id=uuid.UUID(summit["id"]),
            source_name="gdelt_news",
            external_id="gdelt-e2e-1",
            url="https://www.reuters.com/world/europe/warsaw-defense-summit/?utm_source=feed",
            title="reuters.com: Allied leaders meet in Warsaw on eastern flank defense",
            published_at=article_written_at,
            source_updated_at=article_updated_at,
            fetched_at=article_written_at + timedelta(minutes=15),
        )
    )
    await db_session.commit()

    # 2. Promote news references into first-class Publication entities
    promo = await client.post("/api/system/promote-publications?limit=100")
    assert promo.status_code == 200
    assert promo.json()["publications_created"] == 1
    assert promo.json()["mentions_created"] == 1

    # Verify Publication's published_at & source_updated_at are strictly separate from Event's occurred_at
    ev_pubs = (await client.get(f"/api/events/{summit['id']}/publications")).json()
    assert ev_pubs["total"] == 1
    pub_conn = ev_pubs["items"][0]
    assert pub_conn["counterpart_publisher"] == "Reuters"
    assert (
        pub_conn["counterpart_url"]
        == "https://reuters.com/world/europe/warsaw-defense-summit"
    )
    assert pub_conn["counterpart_published_at"] == article_written_at.isoformat()
    assert pub_conn["counterpart_source_updated_at"] == article_updated_at.isoformat()
    assert pub_conn["counterpart_occurred_at"] is None  # Separate from event date!

    # 3. Run smart deduplication across all entity types (merges Tusk duplicate + repairs Warsaw person)
    dedup = await client.post("/api/system/deduplicate?dry_run=false")
    assert dedup.status_code == 200
    d_stats = dedup.json()
    assert d_stats["misclassified_repaired"] == 1
    assert d_stats["entities_merged"] >= 1
    assert (await client.get(f"/api/persons/{tusk_dup['id']}")).status_code == 404
    assert (
        await client.get(f"/api/persons/{warsaw_bogus_person['id']}")
    ).status_code == 404

    # 4. Run bio enrichment pipeline (replaces Tusk placeholder bio + attaches Wikipedia link)
    def _mock_wiki(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "query": {
                    "pages": [
                        {
                            "title": "Donald Tusk",
                            "lastrevid": 777888,
                            "extract": "Donald Franciszek Tusk is a Polish politician who has served as Prime Minister of Poland since December 2023.",
                            "pageprops": {"wikibase_item": "Q44761"},
                        },
                        {
                            "title": "NATO",
                            "lastrevid": 888999,
                            "extract": "The North Atlantic Treaty Organization is a 32-member intergovernmental military alliance.",
                            "pageprops": {"wikibase_item": "Q7184"},
                        },
                    ]
                }
            },
        )

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(_mock_wiki)
    ) as mock_http:
        enrich_stats = await run_description_enrichment_pipeline(
            db_session, limit=50, http_client=mock_http
        )
    assert enrich_stats.enriched_count == 2

    # 5. Refresh persisted link weights (e^(x/24+2)-1 curve) & compute hybrid people vectors/similarities
    weights = await client.post("/api/system/refresh-weights")
    assert weights.status_code == 200
    assert weights.json()["links_processed"] >= 5

    sims = await client.post("/api/system/compute-similarities?top_k=5&min_score=0.05")
    assert sims.status_code == 200
    assert sims.json()["people_processed"] == 2
    assert sims.json()["similarity_pairs_stored"] >= 2

    # 6. Verify People Feed endpoint (ranked people + dynamic events + Wikipedia source)
    feed = (
        await client.get(
            "/api/persons?sort=relevance&scope=POLAND&include_sources=true"
            "&include_connections=true&connection_entity_type=event"
            "&dynamic_connections=true&max_connections_per_entity=10"
        )
    ).json()
    assert feed["total"] == 2
    tusk_row = next(p for p in feed["items"] if p["id"] == tusk["id"])
    assert "Prime Minister of Poland" in tusk_row["description"]
    assert any(s["source_name"] == "wikipedia" for s in tusk_row["sources"])
    assert len(tusk_row["top_connections"]) == 1
    assert tusk_row["top_connections"][0]["counterpart_type"] == "event"
    assert (
        tusk_row["top_connections"][0]["counterpart_name"]
        == "Warsaw Eastern Flank Defense Summit"
    )

    # 7. Verify Person Details SQL-paginated connections + Similar People endpoint
    detail_conns = (
        await client.get(
            f"/api/persons/{tusk['id']}/connections?page=1&page_size=10&include_sources=true"
        )
    ).json()
    assert detail_conns["total"] == 2  # Event + relinked NATO membership

    similar = (await client.get(f"/api/persons/{tusk['id']}/similar?limit=5")).json()
    assert len(similar) == 1
    assert similar[0]["id"] == sikorski["id"]
    assert similar[0]["shared_events"] == 1
    assert similar[0]["shared_orgs"] == 1

    # Confirm Warsaw place received the repaired LOCATED_IN edge from summit
    warsaw_conns = (await client.get("/api/connections?page_size=50")).json()["items"]
    assert any(
        c["source_id"] == summit["id"]
        and c["target_id"] == warsaw["id"]
        and c["label"] == "LOCATED_IN"
        for c in warsaw_conns
    )
