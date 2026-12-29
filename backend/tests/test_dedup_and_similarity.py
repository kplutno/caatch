import uuid
from datetime import datetime

import pytest
from httpx import AsyncClient
from sqlmodel.ext.asyncio.session import AsyncSession

from app.models.source import SourceReference


@pytest.mark.asyncio
async def test_smart_dedup_merges_true_duplicates_and_vetoes_false_positives(
    client: AsyncClient,
    db_session: AsyncSession,
):
    """Verify context-aware deduplication merges variants safely while honoring safety vetoes."""
    # 1. Duplicate person variant: Wikidata "Donald Trump" vs GDELT "Donald J. Trump"
    p_wd = (
        await client.post(
            "/api/persons",
            json={
                "name": "Donald Trump",
                "external_id": "Q22686",
                "country_code": "US",
                "occurred_at": "1946-06-14T00:00:00",
                "description": "45th and 47th President of the United States.",
            },
        )
    ).json()
    p_dup = (
        await client.post(
            "/api/persons",
            json={
                "name": "Donald J. Trump",
                "external_id": "gdelt_person:donald_j_trump",
                "country_code": "US",
                "description": "US President Donald Trump in Washington.",
            },
        )
    ).json()

    # 2. Father vs Son veto: George H. W. Bush (1924) vs George W. Bush (1946) MUST NOT merge
    bush_sr = (
        await client.post(
            "/api/persons",
            json={
                "name": "George H. W. Bush",
                "country_code": "US",
                "occurred_at": "1924-06-12T00:00:00",
            },
        )
    ).json()
    bush_jr = (
        await client.post(
            "/api/persons",
            json={
                "name": "George W. Bush",
                "country_code": "US",
                "occurred_at": "1946-07-06T00:00:00",
            },
        )
    ).json()

    # 3. Duplicate places in same country ("Warsaw" + "Warszawa" in PL) vs different country ("Warsaw" in US)
    warsaw_pl = (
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
    warszawa_pl = (
        await client.post(
            "/api/places",
            json={
                "name": "Warszawa",
                "country_code": "PL",
                "place_kind": "city",
                "latitude": 52.23,
                "longitude": 21.01,
            },
        )
    ).json()
    warsaw_us = (
        await client.post(
            "/api/places",
            json={
                "name": "Warsaw",
                "country_code": "US",
                "place_kind": "city",
                "latitude": 41.2381,
                "longitude": -85.853,
            },
        )
    ).json()

    # Attach an event and a provenance source to the duplicate person to verify relinking
    ev = (
        await client.post(
            "/api/events",
            json={"name": "2026 Summit", "occurred_at": "2026-05-01T00:00:00"},
        )
    ).json()
    await client.post(
        "/api/connections",
        json={"source_id": p_dup["id"], "target_id": ev["id"], "label": "ATTENDED"},
    )
    db_session.add(
        SourceReference(
            target_type="person",
            target_id=uuid.UUID(p_dup["id"]),
            source_name="gdelt_news",
            external_id="g1",
            url="https://news.example.com/trump-summit",
            fetched_at=datetime(2026, 12, 28, 12, 0),
        )
    )
    await db_session.commit()

    # Dry-run finds clusters without deleting rows
    from app.batch_jobs import run_batch_job

    dry = await run_batch_job(db_session, "deduplicate", dry_run=True)
    assert dry["clusters_found"] >= 2
    assert (await client.get(f"/api/persons/{p_dup['id']}")).status_code == 200

    # Real run merges duplicates safely
    r = await run_batch_job(db_session, "deduplicate", dry_run=False)
    assert r["entities_merged"] == 2
    assert r["connections_relinked"] == 1
    assert r["sources_relinked"] == 1

    # Canonical Donald Trump now has the relinked event and relinked provenance source
    trump_detail = (
        await client.get(
            f"/api/persons/{p_wd['id']}?include_sources=true&include_connections=true"
        )
    ).json()
    assert len(trump_detail["top_connections"]) == 1
    assert trump_detail["top_connections"][0]["counterpart_name"] == "2026 Summit"
    assert len(trump_detail["sources"]) == 1
    assert trump_detail["sources"][0]["url"] == "https://news.example.com/trump-summit"

    # Both Bushes survived (birth-year veto worked!)
    assert (await client.get(f"/api/persons/{bush_sr['id']}")).status_code == 200
    assert (await client.get(f"/api/persons/{bush_jr['id']}")).status_code == 200

    # Warsaw PL survived, Warszawa PL merged, Warsaw US untouched!
    assert (await client.get(f"/api/places/{warsaw_pl['id']}")).status_code == 200
    assert (await client.get(f"/api/places/{warszawa_pl['id']}")).status_code == 404
    assert (await client.get(f"/api/places/{warsaw_us['id']}")).status_code == 200


@pytest.mark.asyncio
async def test_dedup_repairs_misclassified_gdelt_place_persons(
    client: AsyncClient, db_session: AsyncSession
):
    """GDELT NER false positives like 'Los Angeles' tagged as person are repaired to place."""
    la_place = (
        await client.post(
            "/api/places",
            json={"name": "Los Angeles", "external_id": "Q65", "country_code": "US"},
        )
    ).json()
    la_bogus_person = (
        await client.post(
            "/api/persons",
            json={
                "name": "Los Angeles",
                "external_id": "gdelt_person:los angeles",
                "country_code": "US",
            },
        )
    ).json()
    ev = (
        await client.post(
            "/api/events",
            json={"name": "LA Policy Forum", "occurred_at": "2026-12-28T00:00:00"},
        )
    ).json()
    await client.post(
        "/api/connections",
        json={
            "source_id": la_bogus_person["id"],
            "target_id": ev["id"],
            "label": "ATTENDED",
        },
    )

    from app.batch_jobs import run_batch_job

    resp = await run_batch_job(db_session, "deduplicate", dry_run=False)
    assert resp["misclassified_repaired"] == 1

    # Bogus person row is gone, canonical Place survives and now has the relinked event!
    assert (
        await client.get(f"/api/persons/{la_bogus_person['id']}")
    ).status_code == 404
    assert (await client.get(f"/api/places/{la_place['id']}")).status_code == 200
    conns = (await client.get("/api/connections?page_size=20")).json()["items"]
    assert any(
        c["source_id"] == ev["id"]
        and c["target_id"] == la_place["id"]
        and c["label"] == "LOCATED_IN"
        for c in conns
    )


@pytest.mark.asyncio
async def test_people_vector_and_similarity_pipeline(
    client: AsyncClient, db_session: AsyncSession
):
    """Hybrid 128-dim vector + inverted-index Top-K similarity ranks related leaders highest."""
    p1 = (
        await client.post(
            "/api/persons",
            json={
                "name": "Donald Tusk",
                "country_code": "PL",
                "occurred_at": "1957-04-22T00:00:00",
                "description": "European prime minister focused on NATO security and European Union defense.",
            },
        )
    ).json()
    p2 = (
        await client.post(
            "/api/persons",
            json={
                "name": "Ursula von der Leyen",
                "country_code": "DE",
                "occurred_at": "1958-10-08T00:00:00",
                "description": "European Union leader focused on NATO security and European defense policy.",
            },
        )
    ).json()
    p3 = (
        await client.post(
            "/api/persons",
            json={
                "name": "Tokugawa Ieyasu",
                "country_code": "JP",
                "occurred_at": "1543-01-31T00:00:00",
                "description": "Founder of the Tokugawa shogunate in feudal Japan.",
            },
        )
    ).json()

    eu = (
        await client.post("/api/organizations", json={"name": "European Union"})
    ).json()
    summit = (
        await client.post(
            "/api/events",
            json={
                "name": "Brussels NATO Defense Summit",
                "occurred_at": "2026-06-01T00:00:00",
            },
        )
    ).json()

    for pid in (p1["id"], p2["id"]):
        await client.post(
            "/api/connections",
            json={"source_id": pid, "target_id": eu["id"], "label": "MEMBER_OF"},
        )
        await client.post(
            "/api/connections",
            json={"source_id": pid, "target_id": summit["id"], "label": "ATTENDED"},
        )

    from app.batch_jobs import run_batch_job

    await run_batch_job(db_session, "refresh_weights")
    stats = await run_batch_job(
        db_session, "compute_similarities", top_k=5, min_score=0.05
    )
    assert stats["people_processed"] == 3
    assert stats["vectors_stored"] == 3
    assert stats["vector_dim"] == 128
    assert stats["similarity_pairs_stored"] >= 2

    similar_to_tusk = (
        await client.get(f"/api/persons/{p1['id']}/similar?limit=5")
    ).json()
    assert len(similar_to_tusk) >= 1
    top_match = similar_to_tusk[0]
    assert top_match["id"] == p2["id"]
    assert top_match["score"] > 0.5
    assert top_match["shared_events"] == 1
    assert top_match["shared_orgs"] == 1
    assert any("Brussels" in r or "European Union" in r for r in top_match["reasons"])
    assert all(item["id"] != p3["id"] for item in similar_to_tusk)


@pytest.mark.asyncio
async def test_dedup_across_events_orgs_places_and_publications(
    client: AsyncClient, db_session: AsyncSession
):
    """Verify multi-type deduplication works for events, organizations, places, and publications."""
    # 1. Organizations: "EU" vs "European Union" (alias), and "Acme Corp." vs "The Acme" (suffix/article)
    org_eu_wd = (
        await client.post(
            "/api/organizations",
            json={
                "name": "European Union",
                "external_id": "Q458",
                "country_code": "BE",
            },
        )
    ).json()
    org_eu_dup = (
        await client.post(
            "/api/organizations",
            json={"name": "EU", "external_id": "gdelt_org:eu", "country_code": "BE"},
        )
    ).json()
    org_acme_1 = (
        await client.post(
            "/api/organizations",
            json={"name": "Acme Corp.", "country_code": "US"},
        )
    ).json()
    org_acme_2 = (
        await client.post(
            "/api/organizations",
            json={"name": "The Acme", "country_code": "US"},
        )
    ).json()

    # 2. Places: "City of Krakow" vs "Krakow" in PL (prefix normalization + overlapping geo grid)
    pl_krakow_wd = (
        await client.post(
            "/api/places",
            json={
                "name": "Krakow",
                "external_id": "Q31487",
                "country_code": "PL",
                "place_kind": "city",
                "latitude": 50.0647,
                "longitude": 19.9450,
            },
        )
    ).json()
    pl_krakow_dup = (
        await client.post(
            "/api/places",
            json={
                "name": "City of Krakow",
                "country_code": "PL",
                "place_kind": "city",
                "latitude": 50.0610,
                "longitude": 19.9380,
            },
        )
    ).json()

    # 3. Events: adjacent-day midnight-straddling breaking news events sharing participants + location
    leader = (
        await client.post("/api/persons", json={"name": "Radoslaw Sikorski"})
    ).json()
    ev_day1 = (
        await client.post(
            "/api/events",
            json={
                "name": "NATO Ministers Hold Emergency Defense Talks in Krakow",
                "country_code": "PL",
                "occurred_at": "2026-12-27T23:45:00",
            },
        )
    ).json()
    ev_day2 = (
        await client.post(
            "/api/events",
            json={
                "name": "NATO Defense Ministers Hold Emergency Talks in Krakow",
                "country_code": "PL",
                "occurred_at": "2026-12-28T00:30:00",
            },
        )
    ).json()
    # Distinct annual summit 1 year later MUST NOT merge (7-day veto)
    ev_next_year = (
        await client.post(
            "/api/events",
            json={
                "name": "NATO Ministers Hold Emergency Defense Talks in Krakow",
                "country_code": "PL",
                "occurred_at": "2027-12-28T00:30:00",
            },
        )
    ).json()
    for ev_id in (ev_day1["id"], ev_day2["id"]):
        await client.post(
            "/api/connections",
            json={"source_id": leader["id"], "target_id": ev_id, "label": "ATTENDED"},
        )
        await client.post(
            "/api/connections",
            json={
                "source_id": ev_id,
                "target_id": pl_krakow_wd["id"],
                "label": "LOCATED_IN",
            },
        )

    # 4. Publications: same article with tracking params + same-outlet duplicate within ±2 days
    pub_1 = (
        await client.post(
            "/api/publications",
            json={
                "name": "NATO Ministers Meet in Krakow on Eastern Flank",
                "url": "https://www.reuters.com/world/nato-krakow-talks",
                "publisher": "Reuters",
                "occurred_at": "2026-12-28T08:00:00",
            },
        )
    ).json()
    pub_2 = (
        await client.post(
            "/api/publications",
            json={
                "name": "NATO Ministers Meet in Krakow on Eastern Flank",
                "url": "https://reuters.com/world/nato-krakow-talks?utm_source=twitter",
                "publisher": "Reuters",
                "occurred_at": "2026-12-28T09:00:00",
            },
        )
    ).json()
    pub_3_same_outlet = (
        await client.post(
            "/api/publications",
            json={
                "name": "NATO Ministers Meet in Krakow on Eastern Flank!",
                "url": "https://reuters.com/world/europe/nato-krakow-talks-updated",
                "publisher": "Reuters",
                "occurred_at": "2026-12-29T08:00:00",
            },
        )
    ).json()
    # Different outlet covering the same story stays a distinct publication
    pub_other_outlet = (
        await client.post(
            "/api/publications",
            json={
                "name": "NATO Ministers Meet in Krakow on Eastern Flank",
                "url": "https://apnews.com/article/nato-krakow-talks",
                "publisher": "Associated Press",
                "occurred_at": "2026-12-28T09:30:00",
            },
        )
    ).json()

    from app.batch_jobs import run_batch_job

    stats = await run_batch_job(db_session, "deduplicate", dry_run=False)
    # Expected merges: EU(1) + Acme(1) + Krakow(1) + adjacent-day Event(1) + Publications(2) = 6
    assert stats["entities_merged"] == 6

    # Organizations
    assert (
        await client.get(f"/api/organizations/{org_eu_wd['id']}")
    ).status_code == 200
    assert (
        await client.get(f"/api/organizations/{org_eu_dup['id']}")
    ).status_code == 404
    orgs_remaining = (await client.get("/api/organizations")).json()["items"]
    assert (
        len(
            [
                o
                for o in orgs_remaining
                if o["id"] in (org_acme_1["id"], org_acme_2["id"])
            ]
        )
        == 1
    )

    # Places
    assert (await client.get(f"/api/places/{pl_krakow_wd['id']}")).status_code == 200
    assert (await client.get(f"/api/places/{pl_krakow_dup['id']}")).status_code == 404

    # Events: adjacent-day merged into 1, next-year summit preserved
    events_remaining = (await client.get("/api/events")).json()["items"]
    assert (
        len([e for e in events_remaining if e["id"] in (ev_day1["id"], ev_day2["id"])])
        == 1
    )
    assert (await client.get(f"/api/events/{ev_next_year['id']}")).status_code == 200

    # Publications: 3 Reuters duplicates collapsed to 1, AP News preserved
    pubs_remaining = (await client.get("/api/publications")).json()["items"]
    assert (
        len(
            [
                p
                for p in pubs_remaining
                if p["id"] in (pub_1["id"], pub_2["id"], pub_3_same_outlet["id"])
            ]
        )
        == 1
    )
    assert (
        await client.get(f"/api/publications/{pub_other_outlet['id']}")
    ).status_code == 200


@pytest.mark.asyncio
async def test_dedup_repairs_multilingual_non_persons_and_merges_polish_l_variants(
    client: AsyncClient,
    db_session: AsyncSession,
):
    """Estados Unidos & non-human bios are repaired; Polish ł/Ł variants merge cleanly."""
    us_place = (
        await client.post(
            "/api/places",
            json={"name": "United States", "external_id": "Q30", "country_code": "US"},
        )
    ).json()
    bad_country = (
        await client.post(
            "/api/persons",
            json={
                "name": "Estados Unidos",
                "external_id": "gdelt_person:estados unidos",
                "description": "The United States of America is a country primarily located in North America.",
            },
        )
    ).json()
    bad_company = (
        await client.post(
            "/api/persons",
            json={
                "name": "Acme Ventures",
                "external_id": "gdelt_person:acme ventures",
                "description": "Acme Ventures is an American privately-held venture capital firm.",
            },
        )
    ).json()
    ev = (
        await client.post(
            "/api/events",
            json={"name": "Trade Policy Announcement", "country_code": "US"},
        )
    ).json()
    await client.post(
        "/api/connections",
        json={
            "source_id": bad_country["id"],
            "target_id": ev["id"],
            "label": "ATTENDED",
        },
    )

    p_pl = (
        await client.post(
            "/api/persons",
            json={
                "name": "Radosław Sikorski",
                "external_id": "Q58085",
                "country_code": "PL",
                "occurred_at": "1963-02-23T00:00:00",
            },
        )
    ).json()
    p_ascii = (
        await client.post(
            "/api/persons",
            json={
                "name": "Radoslaw Sikorski",
                "external_id": "gdelt_person:radoslaw sikorski",
                "country_code": "PL",
            },
        )
    ).json()
    assert p_pl["id"] != p_ascii["id"]

    from app.batch_jobs import run_batch_job
    from app.models.entity import EntityType

    stats = await run_batch_job(
        db_session, "deduplicate", entity_type=EntityType.person
    )
    assert stats["misclassified_repaired"] >= 2
    assert stats["entities_merged"] >= 1

    assert (await client.get(f"/api/persons/{bad_country['id']}")).status_code == 404
    assert (await client.get(f"/api/persons/{bad_company['id']}")).status_code == 404
    assert (await client.get(f"/api/places/{us_place['id']}")).status_code == 200

    sikorskis = (await client.get("/api/persons?search=Sikorski")).json()["items"]
    assert len(sikorskis) == 1
    assert sikorskis[0]["external_id"] == "Q58085"
