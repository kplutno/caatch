"""Tests for event-driven lightweight publication embedding & event-grouping pipeline."""

from datetime import UTC, datetime, timedelta

import pytest
from httpx import AsyncClient
from sqlmodel.ext.asyncio.session import AsyncSession

from app.services.event_clustering_pipeline import (
    build_hybrid_embedding,
    cosine_similarity,
)


def test_lightweight_embeddings_align_inflected_polish_and_cross_lingual_entities() -> (
    None
):
    import uuid

    tusk_id = uuid.uuid4()
    zelensky_id = uuid.uuid4()
    now = datetime(2026, 12, 29, 10, 0, 0)

    v_pl, _ = build_hybrid_embedding(
        title="Tusk i Sikorski rozmawiali z Zełenskim o bezpieczeństwie Europy",
        description="Rozmowy w Warszawie o obronie.",
        country_code="PL",
        timestamp=now,
        linked_entity_ids=[tusk_id, zelensky_id],
    )
    v_pl_inflected, _ = build_hybrid_embedding(
        title="Spotkanie Tuska i Sikorskiego z Zełenskim w sprawie bezpieczeństwa",
        description="Warszawa omawia obronę Europy.",
        country_code="PL",
        timestamp=now + timedelta(hours=2),
        linked_entity_ids=[tusk_id, zelensky_id],
    )
    v_unrelated, _ = build_hybrid_embedding(
        title="Local football club announces new stadium roof renovation",
        description="Sports update from Lisbon.",
        country_code="PT",
        timestamp=now - timedelta(days=40),
        linked_entity_ids=[uuid.uuid4()],
    )

    sim_related = cosine_similarity(v_pl, v_pl_inflected)
    sim_unrelated = cosine_similarity(v_pl, v_unrelated)
    assert sim_related > 0.65
    assert sim_unrelated < 0.25


@pytest.mark.asyncio
async def test_event_driven_publication_creation_groups_to_active_event_and_skips_old_events(
    client: AsyncClient,
    db_session: AsyncSession,
) -> None:
    now = datetime.now(UTC).replace(tzinfo=None)
    # Create an active recent event and an old historical event (> 7 days ago)
    active_ev = (
        await client.post(
            "/api/events",
            json={
                "name": "Warsaw hosts European security summit with Donald Tusk",
                "description": "European leaders discuss defense funding in Warsaw.",
                "country_code": "PL",
                "occurred_at": (now - timedelta(hours=4)).isoformat(),
            },
        )
    ).json()
    old_ev = (
        await client.post(
            "/api/events",
            json={
                "name": "Warsaw hosts European security summit with Donald Tusk",
                "description": "Historical 2024 meeting in Warsaw.",
                "country_code": "PL",
                "occurred_at": (now - timedelta(days=30)).isoformat(),
            },
        )
    ).json()

    # Creating a new Publication enqueues lightweight dirty work (no sync clustering)
    new_pub = (
        await client.post(
            "/api/publications",
            json={
                "name": "European security summit in Warsaw led by Donald Tusk",
                "description": "Defense funding talks continue in Warsaw.",
                "url": "https://tvn24.pl/polska/warsaw-security-summit-2026",
                "publisher": "TVN24",
                "country_code": "PL",
                "published_at": (now - timedelta(hours=1)).isoformat(),
            },
        )
    ).json()

    # Offline/nearline clustering batch job embeds the new publication and matches active events
    from app.batch_jobs import run_batch_job

    first_run = await run_batch_job(db_session, "cluster_events", only_unembedded=True)
    assert first_run["publications_scanned"] == 1
    assert first_run["links_created"] >= 1

    # The active event gained the new publication as a mention
    active_pubs = (
        await client.get(f"/api/events/{active_ev['id']}/publications")
    ).json()["items"]
    assert any(p["counterpart_id"] == new_pub["id"] for p in active_pubs)

    # The 30-day-old historical event was frozen and NOT linked!
    old_pubs = (await client.get(f"/api/events/{old_ev['id']}/publications")).json()[
        "items"
    ]
    assert all(p["counterpart_id"] != new_pub["id"] for p in old_pubs)

    # Repeat incremental batch run skips already-embedded publications (0 redundant work!)
    inc_stats = await run_batch_job(db_session, "cluster_events", only_unembedded=True)
    assert inc_stats["mode"] == "incremental"
    assert inc_stats["publications_scanned"] == 0
    assert inc_stats["links_created"] == 0
