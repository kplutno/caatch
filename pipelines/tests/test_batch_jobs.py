"""Comprehensive unit tests for all moved batch jobs & YAML-to-DB reference sync in `caatch_pipelines`."""

from __future__ import annotations

import json
import logging
import queue
from datetime import UTC, datetime, timedelta

import httpx
import pytest
import pytest_asyncio
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.pool import StaticPool
from sqlmodel import SQLModel, select
from sqlmodel.ext.asyncio.session import AsyncSession

from caatch_pipelines.db_models import (
    Connection,
    ConnectionLabel,
    Entity,
    EntityAlias,
    EntityType,
    GeoScopeConfig,
    MediaOutlet,
    PipelineRun,
    PoliticalLeaning,
    ReliabilityTier,
    SourceReference,
    WeightPolicyConfig,
)
from caatch_pipelines.jobs.dedup_pipeline import is_junk_person_name
from caatch_pipelines.jobs.enrichment_pipeline import (
    run_description_enrichment_pipeline,
)
from caatch_pipelines.jobs.freshness import (
    PAIR_WEIGHT_POLICIES,
    compute_entity_relevance_score,
    evaluate_connection_freshness,
    load_db_weight_policy_overrides,
)
from caatch_pipelines.jobs.quality_pipeline import GOLDEN_LINK_EXPECTATIONS
from caatch_pipelines.jobs.weight_pipeline import run_link_weight_pipeline
from caatch_pipelines.logging_utils import (
    PipelineECSJsonFormatter,
    _NonBlockingQueueHandler,
    pipeline_log_context,
)
from caatch_pipelines.orchestrator import CONSOLIDATED_PIPELINES, run_batch_stage
from caatch_pipelines.reference_data import (
    load_entity_filters_yaml,
    load_geo_scopes_yaml,
    load_golden_links_yaml,
    load_media_outlets_yaml,
    load_publishers_yaml,
    load_weight_policies_yaml,
    sync_reference_data_to_db,
)


@pytest_asyncio.fixture
async def db_session():
    engine = create_async_engine(
        "sqlite+aiosqlite:///:memory:",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    async with engine.begin() as conn:
        await conn.run_sync(SQLModel.metadata.create_all)
    factory = async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
    async with factory() as session:
        yield session
    await engine.dispose()


def test_static_yaml_data_files_load_cleanly() -> None:
    outlets = load_media_outlets_yaml()
    scopes = load_geo_scopes_yaml()
    default_pol, pair_pols = load_weight_policies_yaml()
    golden = load_golden_links_yaml()
    filters = load_entity_filters_yaml()
    publishers = load_publishers_yaml()

    assert len(outlets) >= 200
    assert len(scopes) >= 15
    assert default_pol["base_weight"] == pytest.approx(1.0)
    assert len(pair_pols) >= 10
    assert len(golden) == len(GOLDEN_LINK_EXPECTATIONS) >= 14
    assert "estados unidos" in set(filters["non_person_exact"])
    assert "reuters.com" in publishers["publisher_names"]
    assert len(CONSOLIDATED_PIPELINES) == 4


@pytest.mark.asyncio
async def test_yaml_reference_sync_loads_db_and_preserves_human_overrides(
    db_session: AsyncSession,
) -> None:
    first = await sync_reference_data_to_db(db_session)
    assert first["geo_scopes_inserted"] >= 15
    assert first["weight_policies_inserted"] >= 10
    assert first["media_outlets_inserted"] >= 200

    # Simulate moderator/admin editing a scope, weight policy, and media outlet in DB
    eu_scope = await db_session.get(GeoScopeConfig, "EU")
    assert eu_scope is not None
    eu_scope.country_codes_csv = "PL,DE,FR"
    eu_scope.human_verified = True

    wp = await db_session.get(WeightPolicyConfig, "person:ATTENDED:event")
    assert wp is not None
    wp.base_weight = 2.75
    wp.human_verified = True

    reuters = await db_session.get(MediaOutlet, "reuters.com")
    assert reuters is not None
    reuters.is_filtered_out = True
    reuters.human_verified = True

    db_session.add_all([eu_scope, wp, reuters])
    await db_session.commit()

    # Re-syncing from YAML MUST preserve every human_verified DB edit!
    second = await sync_reference_data_to_db(db_session)
    assert second["geo_scopes_preserved"] >= 1
    assert second["weight_policies_preserved"] >= 1
    assert second["media_outlets_preserved"] >= 1

    assert (await db_session.get(GeoScopeConfig, "EU")).country_codes_csv == "PL,DE,FR"  # type: ignore[union-attr]
    assert (
        await db_session.get(WeightPolicyConfig, "person:ATTENDED:event")
    ).base_weight == pytest.approx(2.75)  # type: ignore[union-attr]
    assert (await db_session.get(MediaOutlet, "reuters.com")).is_filtered_out is True  # type: ignore[union-attr]

    # DB weight policy overrides feed directly into freshness scoring
    orig_base = PAIR_WEIGHT_POLICIES[
        (EntityType.person, ConnectionLabel.ATTENDED, EntityType.event)
    ].base_weight
    try:
        applied = await load_db_weight_policy_overrides(db_session)
        assert applied >= 10
        assert PAIR_WEIGHT_POLICIES[
            (EntityType.person, ConnectionLabel.ATTENDED, EntityType.event)
        ].base_weight == pytest.approx(2.75)
    finally:
        # Restore in-process default after test
        wp.base_weight = orig_base
        db_session.add(wp)
        await db_session.commit()
        await load_db_weight_policy_overrides(db_session)


@pytest.mark.asyncio
async def test_batch_stages_weights_media_dedup_similarity_enrich_and_quality(
    db_session: AsyncSession,
) -> None:
    now = datetime.now(UTC).replace(tzinfo=None)

    p_tusk = Entity(
        type=EntityType.person,
        name="Donald Tusk",
        country_code="PL",
        external_id="Q44761",
        description="Public figure mentioned in European press.",
        ingested_at=now,
    )
    p_tusk_dup = Entity(
        type=EntityType.person,
        name="Donald Tusk",
        country_code="PL",
        external_id="gdelt_person:donald tusk",
        ingested_at=now,
    )
    p_sikorski = Entity(
        type=EntityType.person,
        name="Radosław Sikorski",
        country_code="PL",
        external_id="Q58085",
        description="Polish Foreign Minister focused on NATO and European security.",
        ingested_at=now,
    )
    p_junk = Entity(
        type=EntityType.person,
        name="Estados Unidos",
        external_id="gdelt_person:estados unidos",
        ingested_at=now,
    )
    org_po = Entity(
        type=EntityType.organization,
        name="Civic Platform",
        country_code="PL",
        ingested_at=now,
    )
    pl_warsaw = Entity(
        type=EntityType.place,
        name="Poland",
        country_code="PL",
        ingested_at=now,
    )
    ev_summit = Entity(
        type=EntityType.event,
        name="Warsaw NATO Defense Summit",
        country_code="PL",
        occurred_at=now - timedelta(hours=4),
        ingested_at=now,
    )
    db_session.add_all(
        [p_tusk, p_tusk_dup, p_sikorski, p_junk, org_po, pl_warsaw, ev_summit]
    )
    await db_session.flush()
    tusk_id = p_tusk.id
    tusk_dup_id = p_tusk_dup.id
    summit_id = ev_summit.id

    db_session.add_all(
        [
            Connection(
                source_id=p_tusk.id,
                target_id=ev_summit.id,
                source_type="person",
                target_type="event",
                label=ConnectionLabel.ATTENDED,
            ),
            Connection(
                source_id=p_tusk_dup.id,
                target_id=org_po.id,
                source_type="person",
                target_type="organization",
                label=ConnectionLabel.MEMBER_OF,
            ),
            Connection(
                source_id=p_sikorski.id,
                target_id=ev_summit.id,
                source_type="person",
                target_type="event",
                label=ConnectionLabel.ATTENDED,
            ),
            Connection(
                source_id=p_sikorski.id,
                target_id=org_po.id,
                source_type="person",
                target_type="organization",
                label=ConnectionLabel.MEMBER_OF,
            ),
            Connection(
                source_id=p_tusk.id,
                target_id=pl_warsaw.id,
                source_type="person",
                target_type="place",
                label=ConnectionLabel.LOCATED_IN,
            ),
        ]
    )
    db_session.add(
        SourceReference(
            target_type="event",
            target_id=ev_summit.id,
            source_name="gdelt_news",
            external_id="evt-1",
            url="https://www.reuters.com/world/europe/warsaw-nato-summit/?utm_source=test",
            title="Reuters: NATO leaders meet in Warsaw",
            published_at=now - timedelta(hours=2),
            fetched_at=now,
        )
    )
    await db_session.commit()

    # 1. Promote news source -> Publication entity + MENTIONS
    promo = await run_batch_stage(db_session, "promote_publications", limit=100)
    assert promo["publications_created"] == 1
    assert promo["mentions_created"] == 1

    # 2. Media enrichment seeds YAML outlets & tags Reuters publication as visible
    media = await run_batch_stage(db_session, "media_enrichment")
    assert media["inserted"] >= 200
    assert media["publications_visible"] == 1

    # 3. Deduplication merges Donald Tusk dup & removes misclassified 'Estados Unidos'
    assert is_junk_person_name("A Christmas Carol", "gdelt_person:a christmas carol")
    dedup = await run_batch_stage(db_session, "deduplicate", dry_run=False)
    assert dedup["entities_merged"] >= 1
    assert dedup["misclassified_repaired"] >= 1
    alias = await db_session.get(EntityAlias, tusk_dup_id)
    assert alias is not None and alias.canonical_id == tusk_id

    # 4. Bio enrichment replaces placeholder bio using mocked Wikipedia API
    def _mock_wiki(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "query": {
                    "pages": [
                        {
                            "title": "Donald Tusk",
                            "lastrevid": 123456,
                            "extract": "Donald Tusk is a Polish politician serving as Prime Minister of Poland.",
                            "pageprops": {"wikibase_item": "Q44761"},
                        }
                    ]
                }
            },
        )

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(_mock_wiki)
    ) as mock_http:
        enrich = await run_description_enrichment_pipeline(
            db_session, limit=20, http_client=mock_http
        )
    assert enrich.enriched_count >= 1

    # 5. Refresh weights & compute Top-K similar people
    w_stats = await run_batch_stage(db_session, "refresh_weights")
    assert w_stats["links_updated"] >= 4
    sim_stats = await run_batch_stage(
        db_session, "compute_similarities", top_k=5, min_score=0.05
    )
    assert sim_stats["people_processed"] == 2
    assert sim_stats["similarity_pairs_stored"] >= 2

    # 6. Quality check runs all 13 checks using golden_links.yaml and persists PipelineRun
    qc = await run_batch_stage(db_session, "quality_check")
    assert len(qc["checks"]) == 13
    runs = (await db_session.exec(select(PipelineRun))).all()
    assert any(
        r.pipeline_name == "quality_check" and r.status == "succeeded" for r in runs
    )

    # Freshness scoring & relevance curve sanity check
    refreshed_tusk = await db_session.get(Entity, tusk_id)
    refreshed_summit = await db_session.get(Entity, summit_id)
    assert refreshed_tusk is not None and refreshed_tusk.relevance_score > 0.0
    assert refreshed_summit is not None
    score = evaluate_connection_freshness(
        refreshed_tusk,
        Connection(
            source_id=tusk_id,
            target_id=summit_id,
            label=ConnectionLabel.ATTENDED,
        ),
        refreshed_summit,
        now=now,
    )
    assert score.freshness > 0.7
    assert (
        compute_entity_relevance_score(
            event_weight_sum=score.weight,
            mention_weight_sum=0.0,
            structural_weight_sum=0.0,
            weight_24h=score.weight,
            weight_14d=score.weight,
        )
        > 0.0
    )


def test_source_reliability_scales_both_freshness_and_weight() -> None:
    """Lower-reliability media sources must yield lower freshness AND lower weight."""
    now = datetime.now(UTC).replace(tzinfo=None)
    person = Entity(type=EntityType.person, name="Donald Tusk")
    event = Entity(
        type=EntityType.event,
        name="EU Summit",
        occurred_at=now - timedelta(hours=4),
    )
    conn = Connection(
        source_id=person.id,
        target_id=event.id,
        label=ConnectionLabel.ATTENDED,
    )
    high_score = evaluate_connection_freshness(
        person, conn, event, now=now, source_count=2, avg_reliability=0.95
    )
    low_score = evaluate_connection_freshness(
        person, conn, event, now=now, source_count=2, avg_reliability=0.35
    )
    assert high_score.freshness > low_score.freshness
    assert high_score.weight > low_score.weight * 1.8


def test_non_blocking_queue_handler_preserves_pipeline_run_id_off_caller_thread() -> (
    None
):
    """QueueHandler.prepare() must capture ContextVar on caller thread before QueueListener formats."""
    q: queue.Queue[logging.LogRecord] = queue.Queue(maxsize=16)
    handler = _NonBlockingQueueHandler(q)
    formatter = PipelineECSJsonFormatter(service_name="pipelines")

    with pipeline_log_context("live_sync", run_id="run-abc-123", stage="stream_ingest"):
        rec = logging.LogRecord(
            name="caatch_pipelines.test",
            level=logging.INFO,
            pathname="test.py",
            lineno=1,
            msg="ingested batch",
            args=(),
            exc_info=None,
        )
        handler.emit(rec)

    # Format outside `pipeline_log_context`, simulating the background QueueListener thread
    queued_record = q.get_nowait()
    parsed = json.loads(formatter.format(queued_record))
    assert parsed["pipeline"]["name"] == "live_sync"
    assert parsed["pipeline"]["run_id"] == "run-abc-123"
    assert parsed["pipeline"]["stage"] == "stream_ingest"
    assert parsed["event"]["kind"] == "pipeline_log"


@pytest.mark.asyncio
async def test_weight_pipeline_survives_rollback_without_missing_greenlet(
    db_session: AsyncSession,
) -> None:
    """Detached MediaOutlet lookup must never trigger MissingGreenlet after session.rollback()."""
    now = datetime.now(UTC).replace(tzinfo=None)
    outlet = MediaOutlet(
        domain="reuters.com",
        name="Reuters",
        country_code="GB",
        political_leaning=PoliticalLeaning.CENTER,
        reliability_tier=ReliabilityTier.HIGH,
        reliability_score=0.95,
        is_visible=True,
        is_filtered_out=False,
    )
    person = Entity(type=EntityType.person, name="Ursula von der Leyen")
    ev1 = Entity(type=EntityType.event, name="EU Council Vote", occurred_at=now)
    ev2 = Entity(type=EntityType.event, name="Brussels Briefing", occurred_at=now)
    db_session.add_all([outlet, person, ev1, ev2])
    await db_session.flush()

    c1 = Connection(
        source_id=person.id, target_id=ev1.id, label=ConnectionLabel.ATTENDED
    )
    c2 = Connection(
        source_id=person.id, target_id=ev2.id, label=ConnectionLabel.ATTENDED
    )
    db_session.add_all([c1, c2])
    await db_session.flush()
    db_session.add_all(
        [
            SourceReference(
                target_type="connection",
                target_id=c1.id,
                source_name="reuters",
                external_id="reuters-vote-1",
                title="EU Council Vote",
                url="https://www.reuters.com/world/europe/vote-1",
            ),
            SourceReference(
                target_type="connection",
                target_id=c2.id,
                source_name="reuters",
                external_id="reuters-briefing-2",
                title="Brussels Briefing",
                url="https://www.reuters.com/world/europe/briefing-2",
            ),
        ]
    )
    await db_session.commit()

    # Force a rollback right after batch 1 flush to simulate CockroachDB 40001 retry expiry
    original_commit = db_session.commit
    call_count = 0

    async def _commit_with_rollback() -> None:
        nonlocal call_count
        call_count += 1
        await original_commit()
        if call_count == 1:
            await db_session.rollback()

    db_session.commit = _commit_with_rollback  # type: ignore[method-assign]
    stats = await run_link_weight_pipeline(db_session, batch_size=1, commit=True)
    assert stats.links_updated == 2
    assert stats.entities_updated >= 3
