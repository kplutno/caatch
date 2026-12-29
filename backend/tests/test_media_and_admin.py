"""Tests for Media Outlet Credibility/Leaning, Cross-Spectrum Weighting & Admin HITL API."""

from datetime import UTC, datetime, timedelta

import pytest
from httpx import AsyncClient
from sqlmodel.ext.asyncio.session import AsyncSession

from app.models.entity import Entity, EntityType
from app.services.freshness import compute_provenance_multiplier


def test_provenance_multiplier_rewards_reliability_and_cross_spectrum_corroboration() -> (
    None
):
    high_rel = compute_provenance_multiplier(
        2, avg_reliability=0.95, spectrum_buckets=1
    )
    low_rel = compute_provenance_multiplier(2, avg_reliability=0.35, spectrum_buckets=1)
    assert high_rel > low_rel

    single_pole = compute_provenance_multiplier(
        3, avg_reliability=0.85, spectrum_buckets=1
    )
    two_poles = compute_provenance_multiplier(
        3, avg_reliability=0.85, spectrum_buckets=2
    )
    three_poles = compute_provenance_multiplier(
        3, avg_reliability=0.85, spectrum_buckets=3
    )
    assert three_poles > two_poles > single_pole


@pytest.mark.asyncio
async def test_media_seed_enrichment_and_admin_hitl_workflow(
    client: AsyncClient,
    db_session: AsyncSession,
) -> None:
    now = datetime.now(UTC).replace(tzinfo=None)
    # Seed 2 publications (1 known wire Reuters, 1 unclassified local blog)
    pub_reuters = Entity(
        type=EntityType.publication,
        name="Reuters: NATO ministers meet",
        url="https://www.reuters.com/world/europe/nato-2026",
        publisher="Reuters",
        published_at=now - timedelta(hours=3),
        ingested_at=now,
    )
    pub_unknown = Entity(
        type=EntityType.publication,
        name="LocalBlog: Budget talks",
        url="https://custompolishnews.pl/story/123",
        publisher="custompolishnews.pl",
        published_at=now - timedelta(hours=2),
        ingested_at=now,
    )
    # 1 person with placeholder bio + 1 NER junk person
    person_no_bio = Entity(
        type=EntityType.person,
        name="Jan Kowalski",
        description="Public figure mentioned in Warsaw coverage.",
        relevance_score=42.0,
        ingested_at=now,
    )
    junk_person = Entity(
        type=EntityType.person,
        name="A Christmas Carol",
        relevance_score=10.0,
        ingested_at=now,
    )
    for ent in (pub_reuters, pub_unknown, person_no_bio, junk_person):
        db_session.add(ent)
    await db_session.commit()

    # 1. Seed starter media outlets & apply to publications
    seed_resp = await client.post("/api/admin/media-outlets/seed")
    assert seed_resp.status_code == 200
    seed_data = seed_resp.json()
    assert seed_data["inserted"] >= 40
    assert seed_data["publications_matched"] == 1

    # Verify Reuters publication received center / 0.96 rating
    reuters_read = (await client.get(f"/api/publications/{pub_reuters.id}")).json()
    assert reuters_read["media_leaning"] == "center"
    assert reuters_read["media_reliability"] == pytest.approx(0.96, abs=0.01)

    # 2. Check Admin Overview & HITL Moderation Queue
    ov = (await client.get("/api/admin/overview")).json()
    assert ov["graph"]["total_media_outlets"] >= 40
    assert ov["media_distribution"]["rated_publications"] == 1

    queue = (await client.get("/api/admin/hitl-queue")).json()
    assert "taxonomy" not in queue  # Static filler removed
    unclassified = queue["queues"]["unclassified_media"]
    assert any(u["suggested_domain"] == "custompolishnews.pl" for u in unclassified)
    assert any(p["name"] == "Jan Kowalski" for p in queue["queues"]["missing_top_bios"])
    assert any(
        j["name"] == "A Christmas Carol" for j in queue["queues"]["ner_junk_candidates"]
    )

    # 3. Moderator classifies custompolishnews.pl -> enqueues async media sync & survives re-seed
    mod_media = await client.put(
        "/api/admin/media-outlets",
        json={
            "domain": "custompolishnews.pl",
            "name": "Custom Polish News",
            "country_code": "PL",
            "political_leaning": "center_right",
            "leaning_score": 0.35,
            "reliability_tier": "high",
            "reliability_score": 0.85,
            "notes": "Verified by moderator",
        },
    )
    assert mod_media.status_code == 200
    assert mod_media.json()["outlet"]["human_verified"] is True
    assert mod_media.json()["queued_for_precompute"] is True

    # Offline media enrichment / re-seed propagates ratings while preserving verified outlets
    reseed_apply = await client.post("/api/admin/media-outlets/seed")
    assert reseed_apply.status_code == 200

    unknown_read = (await client.get(f"/api/publications/{pub_unknown.id}")).json()
    assert unknown_read["media_leaning"] == "center_right"
    assert unknown_read["media_reliability"] == pytest.approx(0.85, abs=0.01)

    # Re-seeding preserves moderator-verified outlets
    mod_reuters = await client.put(
        "/api/admin/media-outlets",
        json={
            "domain": "reuters.com",
            "name": "Reuters (Verified)",
            "country_code": "GB",
            "political_leaning": "center",
            "leaning_score": 0.0,
            "reliability_tier": "high",
            "reliability_score": 0.98,
        },
    )
    assert mod_reuters.status_code == 200
    reseed = (await client.post("/api/admin/media-outlets/seed")).json()
    assert reseed["preserved_verified"] >= 1

    # 4. Moderator edits person bio -> locks origin='manual' & purges junk person
    patch_resp = await client.patch(
        f"/api/admin/entities/{person_no_bio.id}",
        json={
            "description": "Polish parliamentarian serving on the Foreign Affairs Committee.",
            "country_code": "PL",
        },
    )
    assert patch_resp.status_code == 200
    assert patch_resp.json()["origin"] == "manual"

    del_resp = await client.delete(f"/api/admin/entities/{junk_person.id}")
    assert del_resp.status_code == 200
    assert (await client.get(f"/api/persons/{junk_person.id}")).status_code == 404

    # 5. Verify SQL pagination metadata across media outlets, HITL queues, and pipeline runs
    media_p1 = (await client.get("/api/admin/media-outlets?page=1&page_size=5")).json()
    media_p2 = (await client.get("/api/admin/media-outlets?page=2&page_size=5")).json()
    assert media_p1["page"] == 1
    assert media_p1["page_size"] == 5
    assert media_p1["total"] >= 40
    assert media_p1["total_pages"] >= 8
    assert len(media_p1["items"]) == 5
    assert {o["domain"] for o in media_p1["items"]}.isdisjoint(
        {o["domain"] for o in media_p2["items"]}
    )

    hitl_pg = (await client.get("/api/admin/hitl-queue?limit=5")).json()
    assert "pagination" in hitl_pg
    assert hitl_pg["pagination"]["unclassified_media"]["page"] == 1
    assert hitl_pg["pagination"]["missing_top_bios"]["page"] == 1
    assert hitl_pg["pagination"]["ner_junk_candidates"]["page"] == 1

    runs_p1 = (await client.get("/api/system/pipeline-runs?page=1&page_size=1")).json()
    assert runs_p1["page"] == 1
    assert runs_p1["page_size"] == 1
    assert runs_p1["total"] >= 2
    assert runs_p1["total_pages"] >= 2
    assert len(runs_p1["items"]) == 1
