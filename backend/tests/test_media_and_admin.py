"""Tests for Media Filtering/Rating, Fast Missing Bios, Duplicate People Review/Merge, & Pipeline Kibana Links."""

import logging
import uuid
from datetime import UTC, datetime, timedelta
from functools import partial

import pytest
from httpx import AsyncClient
from sqlmodel.ext.asyncio.session import AsyncSession

from app.models.connection import Connection, ConnectionLabel
from app.models.entity import Entity, EntityType
from app.models.resilience import EntityAlias
from app.observability import build_kibana_pipeline_logs_url
from app.services.db_resilience import record_pipeline_run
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
async def test_media_seed_filtering_and_admin_hitl_workflow(
    client: AsyncClient,
    db_session: AsyncSession,
) -> None:
    now = datetime.now(UTC).replace(tzinfo=None)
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
    ev = Entity(
        type=EntityType.event,
        name="NATO Ministerial Summit 2026",
        occurred_at=now - timedelta(hours=4),
        ingested_at=now,
    )
    person_high_links = Entity(
        type=EntityType.person,
        name="Jan Kowalski",
        description="Public figure mentioned in Warsaw coverage.",
        connection_count=120,
        relevance_score=42.0,
        ingested_at=now,
    )
    person_low_links = Entity(
        type=EntityType.person,
        name="Adam Nowak",
        description=None,
        connection_count=5,
        relevance_score=99.0,
        ingested_at=now,
    )
    journalist_no_bio = Entity(
        type=EntityType.person,
        name="Reporter X",
        description=None,
        is_journalist=True,
        connection_count=500,
        relevance_score=100.0,
        ingested_at=now,
    )
    junk_person = Entity(
        type=EntityType.person,
        name="A Christmas Carol",
        relevance_score=10.0,
        ingested_at=now,
    )
    for ent in (
        pub_reuters,
        pub_unknown,
        ev,
        person_high_links,
        person_low_links,
        journalist_no_bio,
        junk_person,
    ):
        db_session.add(ent)
    await db_session.flush()
    db_session.add(
        Connection(
            source_id=pub_reuters.id,
            target_id=ev.id,
            source_type=EntityType.publication.value,
            target_type=EntityType.event.value,
            label=ConnectionLabel.MENTIONS,
        )
    )
    db_session.add(
        Connection(
            source_id=pub_unknown.id,
            target_id=ev.id,
            source_type=EntityType.publication.value,
            target_type=EntityType.event.value,
            label=ConnectionLabel.MENTIONS,
        )
    )
    await db_session.commit()

    # 1. Batch media_enrichment job seeds starter outlets, discovers unrated domains, & applies UI visibility
    from app.batch_jobs import run_batch_job

    seed_data = await run_batch_job(db_session, "media_enrichment")
    assert seed_data["inserted"] >= 40
    assert seed_data["publications_matched"] == 1
    assert seed_data["publications_visible"] == 1
    assert seed_data["publications_hidden"] == 1

    # Unrated source is STILL stored in DB, but filtered out from public UI lists & event mentions
    unknown_detail = (await client.get(f"/api/publications/{pub_unknown.id}")).json()
    assert unknown_detail["media_hidden"] is True
    public_pubs = (await client.get("/api/publications")).json()["items"]
    assert [p["id"] for p in public_pubs] == [str(pub_reuters.id)]
    ev_pubs = (await client.get(f"/api/events/{ev.id}/publications")).json()["items"]
    assert [p["counterpart_id"] for p in ev_pubs] == [str(pub_reuters.id)]

    # Discovered unrated domain appears under `visibility=unrated`
    unrated_list = (
        await client.get("/api/admin/media-outlets?visibility=unrated")
    ).json()
    assert any(
        o["domain"] == "custompolishnews.pl" and o["is_filtered_out"] is True
        for o in unrated_list["items"]
    )
    assert unrated_list["counts"]["unrated"] >= 1

    # 2. Fast dedicated missing-bios endpoint sorted strictly by connection_count DESC (excluding journalists)
    bios = (await client.get("/api/admin/missing-bios?page=1&page_size=5")).json()
    bio_names = [p["name"] for p in bios["items"]]
    assert "Reporter X" not in bio_names
    assert bio_names[0] == "Jan Kowalski"
    assert bio_names.index("Jan Kowalski") < bio_names.index("Adam Nowak")

    # 3. 1-click inline PATCH rates custompolishnews.pl -> auto-unfilters & shows in UI immediately
    patch_media = await client.patch(
        "/api/admin/media-outlets/custompolishnews.pl",
        json={
            "political_leaning": "center_right",
            "reliability_tier": "high",
        },
    )
    assert patch_media.status_code == 200
    assert patch_media.json()["outlet"]["is_filtered_out"] is False
    assert patch_media.json()["outlet"]["reliability_score"] == pytest.approx(0.90)
    assert patch_media.json()["publications_updated"] == 1

    public_pubs_after = (await client.get("/api/publications")).json()["items"]
    assert {p["id"] for p in public_pubs_after} == {
        str(pub_reuters.id),
        str(pub_unknown.id),
    }

    # Explicitly filtering out a rated outlet hides it from UI while keeping its rating & DB row
    hide_reuters = await client.patch(
        "/api/admin/media-outlets/reuters.com",
        json={"is_filtered_out": True},
    )
    assert hide_reuters.status_code == 200
    assert hide_reuters.json()["outlet"]["is_filtered_out"] is True
    public_pubs_hidden = (await client.get("/api/publications")).json()["items"]
    assert [p["id"] for p in public_pubs_hidden] == [str(pub_unknown.id)]
    reuters_still_stored = (
        await client.get(f"/api/publications/{pub_reuters.id}")
    ).json()
    assert reuters_still_stored["media_hidden"] is True
    assert reuters_still_stored["media_leaning"] == "center"

    # Re-running batch media_enrichment preserves moderator-verified edits
    reseed = await run_batch_job(db_session, "media_enrichment")
    assert reseed["preserved_verified"] >= 1

    # 4. Moderator edits person bio -> locks origin='manual' & purges junk person
    patch_resp = await client.patch(
        f"/api/admin/entities/{person_high_links.id}",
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


@pytest.mark.asyncio
async def test_duplicate_people_embedding_review_merge_and_dismiss(
    client: AsyncClient,
    db_session: AsyncSession,
) -> None:
    now = datetime.now(UTC).replace(tzinfo=None)

    # Pair 1: True duplicate (variant spelling + matching rich description + shared event)
    p_canonical = Entity(
        type=EntityType.person,
        name="Radosław Sikorski",
        description="Polish politician and diplomat serving as Minister of Foreign Affairs of Poland and former Marshal of the Sejm.",
        country_code="PL",
        external_id="Q317024",
        connection_count=10,
        relevance_score=80.0,
        ingested_at=now,
    )
    p_dup = Entity(
        type=EntityType.person,
        name="Radek Sikorski",
        description="Polish diplomat and politician, Minister of Foreign Affairs of Poland and former Marshal of the Sejm.",
        country_code="PL",
        connection_count=3,
        relevance_score=20.0,
        ingested_at=now,
    )
    # Pair 2: False positive with conflicting birth years (must be vetoed!)
    p_father = Entity(
        type=EntityType.person,
        name="George Bush",
        description="American statesman and president of the United States from Texas.",
        country_code="US",
        occurred_at=datetime(1924, 6, 12),
        connection_count=5,
        ingested_at=now,
    )
    p_son = Entity(
        type=EntityType.person,
        name="George Bush",
        description="American statesman and president of the United States from Texas.",
        country_code="US",
        occurred_at=datetime(1946, 7, 6),
        connection_count=5,
        ingested_at=now,
    )
    # Pair 3: Candidate to dismiss
    p_d1 = Entity(
        type=EntityType.person,
        name="Tomasz Kowalczyk",
        description="Polish economist and member of parliament focused on European energy markets and infrastructure.",
        country_code="PL",
        connection_count=4,
        ingested_at=now,
    )
    p_d2 = Entity(
        type=EntityType.person,
        name="Tomasz Kowalczyk Jr",
        description="Polish economist and member of parliament working on European energy markets and policy.",
        country_code="PL",
        connection_count=2,
        ingested_at=now,
    )
    ev_shared = Entity(
        type=EntityType.event,
        name="EU Foreign Affairs Council Brussels",
        occurred_at=now - timedelta(days=1),
        ingested_at=now,
    )
    ev_only_dup = Entity(
        type=EntityType.event,
        name="Munich Security Panel",
        occurred_at=now - timedelta(days=2),
        ingested_at=now,
    )
    for e in (p_canonical, p_dup, p_father, p_son, p_d1, p_d2, ev_shared, ev_only_dup):
        db_session.add(e)
    await db_session.flush()

    for src, dst in (
        (p_canonical.id, ev_shared.id),
        (p_dup.id, ev_shared.id),
        (p_dup.id, ev_only_dup.id),
    ):
        db_session.add(
            Connection(
                source_id=src,
                target_id=dst,
                source_type=EntityType.person.value,
                target_type=EntityType.event.value,
                label=ConnectionLabel.ATTENDED,
            )
        )
    await db_session.commit()

    # Candidate rows populated offline by the caatch-find-duplicate-people K8s CronJob
    from app.models.duplicate_candidate import PersonDuplicateCandidate

    cand_sikorski = PersonDuplicateCandidate(
        person_a_id=p_canonical.id,
        person_b_id=p_dup.id,
        similarity_score=0.91,
        description_similarity=0.93,
        name_similarity=0.88,
        shared_neighbors=1,
        match_reasons_json='["Description embedding 93%", "Name similarity 88%", "1 shared links"]',
        status="pending",
        created_at=now,
    )
    cand_dismiss = PersonDuplicateCandidate(
        person_a_id=p_d1.id,
        person_b_id=p_d2.id,
        similarity_score=0.79,
        description_similarity=0.82,
        name_similarity=0.80,
        shared_neighbors=0,
        match_reasons_json='["Description embedding 82%", "Name similarity 80%"]',
        status="pending",
        created_at=now,
    )
    db_session.add_all([cand_sikorski, cand_dismiss])
    await db_session.commit()

    queue = (await client.get("/api/admin/duplicate-people?status=pending")).json()
    pairs_by_names = {
        frozenset((item["person_a"]["name"], item["person_b"]["name"])): item
        for item in queue["items"]
    }
    assert frozenset(("Radosław Sikorski", "Radek Sikorski")) in pairs_by_names

    sikorski_cand = pairs_by_names[frozenset(("Radosław Sikorski", "Radek Sikorski"))]
    assert sikorski_cand["similarity_score"] >= 0.65
    assert len(sikorski_cand["reasons"]) >= 1

    # Approve merge keeping Radosław Sikorski
    merge_resp = await client.post(
        f"/api/admin/duplicate-people/{sikorski_cand['id']}/merge",
        json={"keep_id": str(p_canonical.id)},
    )
    assert merge_resp.status_code == 200
    mdata = merge_resp.json()
    assert mdata["keep_id"] == str(p_canonical.id)
    assert mdata["removed_id"] == str(p_dup.id)
    assert mdata["connections_relinked"] == 1
    assert mdata["connections_deduped"] == 1

    # Duplicate deleted, alias recorded permanently, survivor now has both events
    assert (await client.get(f"/api/persons/{p_dup.id}")).status_code == 404
    alias = await db_session.get(EntityAlias, p_dup.id)
    assert alias is not None
    assert alias.canonical_id == p_canonical.id
    assert alias.reason == "human_review_merge"

    # Dismiss pair 3 and confirm it no longer appears in the pending review queue
    k_pair = pairs_by_names[frozenset(("Tomasz Kowalczyk", "Tomasz Kowalczyk Jr"))]
    dis_resp = await client.post(f"/api/admin/duplicate-people/{k_pair['id']}/dismiss")
    assert dis_resp.status_code == 200
    after_q = (await client.get("/api/admin/duplicate-people?status=pending")).json()
    assert all(item["id"] != k_pair["id"] for item in after_q["items"])


@pytest.mark.asyncio
async def test_pipeline_catalog_on_demand_last_5_runs_and_kibana_error_logs(
    client: AsyncClient,
    db_session: AsyncSession,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    monkeypatch.setenv("KIBANA_PUBLIC_URL", "http://localhost:5601")
    monkeypatch.setenv("KIBANA_DATA_VIEW_ID", "caatch-logs-dev")

    # Record 6 runs (5 succeeded + 1 failed) to verify limit=5 cap & Kibana error deep-link
    for idx in range(5):
        await record_pipeline_run(
            db_session,
            "quality_check",
            partial(_async_ok, {"iteration": idx}),
        )

    logger = logging.getLogger("caatch")
    prev_prop = logger.propagate
    logger.propagate = True
    try:
        with caplog.at_level(logging.ERROR, logger="caatch"):
            fail_res = await record_pipeline_run(
                db_session,
                "quality_check",
                _async_boom,
                suppress_errors=True,
            )
    finally:
        logger.propagate = prev_prop

    assert fail_res["status"] == "failed"
    fail_run_id = fail_res["run_id"]
    assert any(
        getattr(r, "pipeline", {}).get("run_id") == fail_run_id
        and getattr(r, "error", {}).get("type") == "RuntimeError"
        for r in caplog.records
    )

    # 1. Pipeline catalog returns tile summary with latest failed run + Kibana link
    cat_resp = await client.get("/api/system/pipelines/catalog")
    assert cat_resp.status_code == 200
    cat_items = {item["pipeline_name"]: item for item in cat_resp.json()["items"]}
    qc = cat_items["quality_check"]
    assert qc["total_runs"] == 6
    assert qc["latest_run"]["status"] == "failed"
    assert qc["latest_run"]["id"] == fail_run_id
    assert "RuntimeError: simulated pipeline crash" in qc["latest_run"]["error_message"]
    assert "Traceback" in (qc["latest_run"]["error_traceback"] or "")
    kibana_url = qc["latest_run"]["kibana_logs_url"]
    assert kibana_url is not None
    assert kibana_url.startswith("http://localhost:5601/app/discover#/")
    assert fail_run_id in kibana_url
    assert "caatch-logs-dev" in kibana_url

    # 2. On-demand last-5-runs endpoint returns strictly the newest 5 runs
    hist_resp = await client.get("/api/system/pipelines/quality_check/runs?limit=5")
    assert hist_resp.status_code == 200
    runs = hist_resp.json()["items"]
    assert len(runs) == 5
    assert runs[0]["id"] == fail_run_id
    assert runs[0]["status"] == "failed"
    assert runs[0]["kibana_logs_url"] == kibana_url

    # Unit check for URL builder when KIBANA_PUBLIC_URL is cleared outside dev Logstash
    monkeypatch.delenv("KIBANA_PUBLIC_URL", raising=False)
    monkeypatch.delenv("LOGSTASH_HTTP_URL", raising=False)
    assert (
        build_kibana_pipeline_logs_url(
            run_id=str(uuid.uuid4()),
            pipeline_name="deduplicate",
            started_at=datetime.now(UTC).replace(tzinfo=None),
        )
        is None
    )


async def _async_ok(payload: dict[str, object]) -> dict[str, object]:
    return payload


async def _async_boom() -> dict[str, object]:
    raise RuntimeError("simulated pipeline crash")


@pytest.mark.asyncio
async def test_storyline_i18n_locale_overlay(
    client: AsyncClient,
    db_session: AsyncSession,
) -> None:
    import json

    person = Entity(
        type=EntityType.person,
        name="Donald Tusk",
        description="Prime Minister of Poland.",
    )
    storyline = Entity(
        type=EntityType.event,
        name="Poland Political Developments",
        description="National storyline tracking 4 developments involving Donald Tusk.",
        is_parent_event=True,
        event_size="major",
        event_scope="national",
        subevent_count=4,
        i18n_json=json.dumps(
            {
                "en": {
                    "name": "Poland Political Developments",
                    "description": "National storyline tracking 4 developments involving Donald Tusk.",
                },
                "pl": {
                    "name": "Polska: wydarzenia polityczne",
                    "description": "Wątek krajowy obejmujący 4 wydarzenia z udziałem Donald Tusk.",
                },
            },
            ensure_ascii=False,
        ),
    )
    db_session.add_all([person, storyline])
    await db_session.commit()
    db_session.add(
        Connection(
            source_id=person.id,
            target_id=storyline.id,
            source_type=EntityType.person.value,
            target_type=EntityType.event.value,
            label=ConnectionLabel.ATTENDED,
            weight=2.0,
            freshness=0.9,
            smart_rank_score=1.8,
        )
    )
    await db_session.commit()

    # Default (no ?lang) returns unified English
    ev_en = (await client.get(f"/api/events/{storyline.id}")).json()
    assert ev_en["name"] == "Poland Political Developments"

    # ?lang=pl serves localized Polish title & description from i18n_json
    ev_pl = (await client.get(f"/api/events/{storyline.id}?lang=pl")).json()
    assert ev_pl["name"] == "Polska: wydarzenia polityczne"
    assert "Wątek krajowy" in ev_pl["description"]

    # Regional tag pl-PL normalizes to base code pl; unknown locale falls back to English
    conn_pl = (
        await client.get(f"/api/persons/{person.id}/connections?lang=pl-PL")
    ).json()
    assert conn_pl["items"][0]["counterpart_name"] == "Polska: wydarzenia polityczne"

    conn_fallback = (
        await client.get(f"/api/persons/{person.id}/connections?lang=zz")
    ).json()
    assert (
        conn_fallback["items"][0]["counterpart_name"] == "Poland Political Developments"
    )


@pytest.mark.asyncio
async def test_homepage_feed_serves_batch_scope_projection_without_runtime_compute(
    client: AsyncClient,
    db_session: AsyncSession,
) -> None:
    import json

    from app.models.projections import PersonFeedScopeMeta, PersonFeedScopeRank

    pid = uuid.uuid4()
    ev_id = uuid.uuid4()
    conn_id = uuid.uuid4()
    now = datetime.now(UTC).replace(tzinfo=None)
    card_payload = {
        "id": str(pid),
        "type": "person",
        "name": "Precomputed European Leader",
        "description": "Materialized by the K8s precompute batch worker.",
        "country_code": "PL",
        "is_fictional": False,
        "is_journalist": False,
        "origin": "ingested",
        "connection_count": 42,
        "relevance_score": 99.5,
        "connection_breakdown": {},
        "top_connections": [
            {
                "id": str(conn_id),
                "label": "ATTENDED",
                "counterpart_id": str(ev_id),
                "counterpart_name": "EU Defense Summit",
                "counterpart_type": "event",
                "freshness": 0.95,
                "weight": 4.2,
                "is_ongoing": False,
            }
        ],
        "sources": [],
    }
    db_session.add(
        PersonFeedScopeMeta(
            scope_key="EUROPE",
            total_count=29366,
            materialized_count=1,
            updated_at=now,
        )
    )
    db_session.add(
        PersonFeedScopeRank(
            scope_key="EUROPE",
            rank_order=1,
            person_id=pid,
            payload_json=json.dumps(card_payload),
            updated_at=now,
        )
    )
    await db_session.commit()

    # Homepage request hits PersonFeedScopeRank + PersonFeedScopeMeta directly (zero entity/count scan!)
    resp = await client.get(
        "/api/persons",
        params={
            "scope": "EUROPE",
            "sort": "relevance",
            "include_connections": "true",
            "include_breakdown": "false",
            "connection_entity_type": "event",
            "dynamic_connections": "true",
            "max_connections_per_entity": 3,
            "page": 1,
            "page_size": 30,
        },
    )
    assert resp.status_code == 200
    body = resp.json()
    assert body["total"] == 29366
    assert len(body["items"]) == 1
    assert body["items"][0]["name"] == "Precomputed European Leader"
    assert (
        body["items"][0]["top_connections"][0]["counterpart_name"]
        == "EU Defense Summit"
    )
