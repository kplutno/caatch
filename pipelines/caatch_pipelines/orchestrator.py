"""Consolidated 4-pipeline orchestrator for Caatch batch compute (`caatch-pipelines`).

Consolidates all batch work into 4 clean, self-contained Kubernetes CronJobs:
1. `projections`       (every 2 min)  — drains `dirty_work_queue` and refreshes affected
   event mentions, person cards, homepage scope rankings, and `admin_overview_projection`.
2. `live-sync`         (every 15 min) — streams GDELT + Polish/European RSS -> Parquet + DB,
   promotes new publications, applies media visibility, embeds active articles & Storylines,
   and refreshes homepage & admin projections.
3. `graph-maintenance` (every 6 h)    — syncs YAML reference configs (`pipelines/data/*.yaml`)
   to DB (preserving `human_verified` edits), refreshes link weights & relevance scores,
   deduplicates & repairs NER entities, enriches Wikipedia bios, runs ONNX duplicate-people
   discovery & Top-K similar people, and refreshes projections.
4. `quality-backup`    (daily 04:00)  — runs all 13 automated quality checks (`golden_links.yaml`),
   emits `quality_report` telemetry to ELK, compacts Parquet partitions & prunes old raw
   slices, and exports a checksummed versioned Parquet database snapshot.
"""

from __future__ import annotations

import time
import traceback
from dataclasses import asdict
from pathlib import Path
from typing import Any

from sqlmodel.ext.asyncio.session import AsyncSession

from caatch_pipelines.config import SeedConfig
from caatch_pipelines.db_models import (
    EntityType,
    create_pipeline_engine,
    create_pipeline_session_factory,
    record_pipeline_run,
)
from caatch_pipelines.duplicate_candidates import discover_duplicate_people_sql
from caatch_pipelines.jobs.dedup_pipeline import run_deduplication_pipeline
from caatch_pipelines.jobs.enrichment_pipeline import (
    run_description_enrichment_pipeline,
)
from caatch_pipelines.jobs.freshness import load_db_weight_policy_overrides
from caatch_pipelines.jobs.media_registry import (
    apply_media_ratings_to_publications,
    seed_default_media_outlets,
)
from caatch_pipelines.jobs.publication_engine import promote_sources_to_publications
from caatch_pipelines.jobs.quality_pipeline import run_quality_evaluation_pipeline
from caatch_pipelines.jobs.similarity_pipeline import run_people_similarity_pipeline
from caatch_pipelines.jobs.weight_pipeline import run_link_weight_pipeline
from caatch_pipelines.logging_utils import (
    emit_pipeline_stage_log,
    emit_quality_report_log,
    pipeline_log_context,
    pipeline_logger,
)
from caatch_pipelines.parent_events import prune_empty_storylines_sql
from caatch_pipelines.precompute import run_ingestion_precompute
from caatch_pipelines.reference_data import sync_reference_data_to_db
from caatch_pipelines.retry import RetryPolicy
from caatch_pipelines.runner import run_stream_cycle
from caatch_pipelines.snapshot import DiskFormat, export_db_snapshot, prune_snapshots
from caatch_pipelines.storage import ParquetStore
from caatch_pipelines.storyline_llm import StorylineLLMConfig

CONSOLIDATED_PIPELINES: tuple[str, ...] = (
    "projections",
    "live-sync",
    "graph-maintenance",
    "quality-backup",
)

BATCH_STAGES: tuple[str, ...] = (
    "sync_reference_data",
    "refresh_weights",
    "deduplicate",
    "compute_similarities",
    "promote_publications",
    "enrich_descriptions",
    "quality_check",
    "media_enrichment",
)


async def run_batch_stage(
    session: AsyncSession,
    stage_name: str,
    *,
    parent_pipeline: str | None = None,
    stale_after_hours: float | None = None,
    batch_size: int = 500,
    entity_type: EntityType | None = None,
    min_similarity: float = 0.84,
    dry_run: bool = False,
    max_merges: int = 500,
    top_k: int = 15,
    min_score: float = 0.10,
    limit: int = 400,
    clear_placeholders: bool = True,
    record_run: bool = True,
) -> dict[str, Any]:
    """Execute one SQL-backed batch stage with correlated non-blocking stage logging."""
    owner = parent_pipeline or stage_name

    async def _dispatch() -> dict[str, Any]:
        t0 = time.perf_counter()
        with pipeline_log_context(owner, stage=stage_name):
            pipeline_logger.info("Stage %s starting", stage_name)
            try:
                if stage_name == "sync_reference_data":
                    out = await sync_reference_data_to_db(session)
                elif stage_name == "refresh_weights":
                    await load_db_weight_policy_overrides(session)
                    out = asdict(
                        await run_link_weight_pipeline(
                            session,
                            stale_after_hours=stale_after_hours,
                            batch_size=batch_size,
                        )
                    )
                elif stage_name == "deduplicate":
                    out = asdict(
                        await run_deduplication_pipeline(
                            session,
                            entity_types=[entity_type]
                            if entity_type is not None
                            else None,
                            min_similarity=min_similarity,
                            dry_run=dry_run,
                            max_merges=max_merges,
                        )
                    )
                elif stage_name == "compute_similarities":
                    out = asdict(
                        await run_people_similarity_pipeline(
                            session, top_k=top_k, min_score=min_score
                        )
                    )
                elif stage_name == "promote_publications":
                    out = asdict(
                        await promote_sources_to_publications(session, limit=limit)
                    )
                elif stage_name == "enrich_descriptions":
                    out = asdict(
                        await run_description_enrichment_pipeline(
                            session,
                            entity_types=[entity_type]
                            if entity_type is not None
                            else None,
                            limit=limit,
                            clear_unresolved_placeholders=clear_placeholders,
                        )
                    )
                elif stage_name == "quality_check":
                    out = (await run_quality_evaluation_pipeline(session)).to_dict()
                    emit_quality_report_log(out)
                elif stage_name == "media_enrichment":
                    seed_stats = await seed_default_media_outlets(session)
                    apply_stats = await apply_media_ratings_to_publications(
                        session, sync_discovered=True
                    )
                    out = {**seed_stats, **apply_stats}
                else:
                    raise ValueError(f"Unknown batch stage {stage_name!r}")

                emit_pipeline_stage_log(
                    owner,
                    stage_name,
                    status="succeeded",
                    duration_ms=(time.perf_counter() - t0) * 1000.0,
                    stats=out if isinstance(out, dict) else {},
                )
                return out
            except Exception as exc:
                pipeline_logger.error(
                    "Stage %s.%s failed: %s: %s",
                    owner,
                    stage_name,
                    type(exc).__name__,
                    exc,
                    exc_info=True,
                )
                emit_pipeline_stage_log(
                    owner,
                    stage_name,
                    status="failed",
                    duration_ms=(time.perf_counter() - t0) * 1000.0,
                    error_type=type(exc).__name__,
                    error_message=str(exc)[:1000],
                    error_traceback=traceback.format_exc(),
                )
                raise

    if record_run:
        return await record_pipeline_run(session, stage_name, _dispatch)
    return await _dispatch()


async def run_projections_pipeline(database_url: str) -> dict[str, Any]:
    """Pipeline 1 (every 2 min): drain `dirty_work_queue` and refresh affected read projections."""
    stats = await run_ingestion_precompute(
        database_url,
        drain_queue=True,
        cluster_unembedded=False,
        limit_event_projections=0,
        limit_person_projections=0,
        storyline_llm_config=StorylineLLMConfig.from_env(),
        pipeline_name="projections",
    )
    return asdict(stats)


async def run_live_sync_pipeline(
    *,
    database_url: str,
    config_path: Path,
    data_dir: Path,
    sinks: list[str] | None = None,
    auto_load: bool = True,
    retry_policy: RetryPolicy | None = None,
) -> dict[str, Any]:
    """Pipeline 2 (every 15 min): stream GDELT + RSS, promote pubs, sync media, & precompute."""
    engine = create_pipeline_engine(database_url)
    session_factory = create_pipeline_session_factory(engine)
    try:
        async with session_factory() as session:

            async def _op() -> dict[str, Any]:
                cfg = SeedConfig.from_yaml(config_path)
                store = ParquetStore(data_dir)
                effective_sinks = list(sinks or ["parquet"])
                if auto_load and database_url not in effective_sinks:
                    effective_sinks.append(database_url)
                with pipeline_log_context("live_sync", stage="stream_ingest"):
                    stream_res = await run_stream_cycle(
                        cfg,
                        store,
                        sink_specs=effective_sinks,
                        retry_policy=retry_policy or RetryPolicy(),
                        auto_load=auto_load,
                        database_url=database_url if auto_load else None,
                    )
                promo = await run_batch_stage(
                    session,
                    "promote_publications",
                    parent_pipeline="live_sync",
                    limit=2000,
                    record_run=False,
                )
                return {
                    "stream": asdict(stream_res),
                    "promote_publications": promo,
                }

            return await record_pipeline_run(session, "live_sync", _op)
    finally:
        await engine.dispose()


async def run_graph_maintenance_pipeline(
    *,
    database_url: str,
    stale_weights_hours: float = 6.0,
    weight_batch_size: int = 500,
    dedup_max_merges: int = 500,
    enrich_limit: int = 300,
    dup_max_people: int = 6000,
    similarity_top_k: int = 15,
    similarity_min_score: float = 0.10,
) -> dict[str, Any]:
    """Pipeline 3 (every 6h): YAML config sync, weights, dedup, bio enrichment, dup scan, similarity, feed refresh."""
    engine = create_pipeline_engine(database_url)
    session_factory = create_pipeline_session_factory(engine)
    try:
        async with session_factory() as session:

            async def _op() -> dict[str, Any]:
                ref_stats = await run_batch_stage(
                    session,
                    "sync_reference_data",
                    parent_pipeline="graph_maintenance",
                    record_run=False,
                )
                media_stats = await run_batch_stage(
                    session,
                    "media_enrichment",
                    parent_pipeline="graph_maintenance",
                    record_run=False,
                )
                weights_stats = await run_batch_stage(
                    session,
                    "refresh_weights",
                    parent_pipeline="graph_maintenance",
                    stale_after_hours=stale_weights_hours,
                    batch_size=weight_batch_size,
                    record_run=False,
                )
                dedup_stats = await run_batch_stage(
                    session,
                    "deduplicate",
                    parent_pipeline="graph_maintenance",
                    max_merges=dedup_max_merges,
                    record_run=False,
                )
                enrich_stats = await run_batch_stage(
                    session,
                    "enrich_descriptions",
                    parent_pipeline="graph_maintenance",
                    limit=enrich_limit,
                    record_run=False,
                )
                sim_stats = await run_batch_stage(
                    session,
                    "compute_similarities",
                    parent_pipeline="graph_maintenance",
                    top_k=similarity_top_k,
                    min_score=similarity_min_score,
                    record_run=False,
                )
                with pipeline_log_context(
                    "graph_maintenance", stage="find_duplicate_people"
                ):
                    t_dup = time.perf_counter()
                    dup_stats = asdict(
                        await discover_duplicate_people_sql(
                            database_url,
                            max_people=dup_max_people,
                            min_score=0.70,
                            max_candidates=250,
                            record_run=False,
                        )
                    )
                    emit_pipeline_stage_log(
                        "graph_maintenance",
                        "find_duplicate_people",
                        status="succeeded",
                        duration_ms=(time.perf_counter() - t_dup) * 1000.0,
                        stats=dup_stats,
                    )
                with pipeline_log_context(
                    "graph_maintenance", stage="prune_empty_storylines"
                ):
                    t_prune = time.perf_counter()
                    prune_res = await prune_empty_storylines_sql(
                        database_url, reconcile_counts=True
                    )
                    prune_stats = {
                        "empty_storylines_pruned": int(
                            prune_res["empty_storylines_pruned"]
                        ),
                        "affected_people": int(prune_res["affected_people"]),
                    }
                    emit_pipeline_stage_log(
                        "graph_maintenance",
                        "prune_empty_storylines",
                        status="succeeded",
                        duration_ms=(time.perf_counter() - t_prune) * 1000.0,
                        stats=prune_stats,
                    )
                with pipeline_log_context("graph_maintenance", stage="feed_refresh"):
                    t_proj = time.perf_counter()
                    proj_stats = asdict(
                        await run_ingestion_precompute(
                            database_url,
                            drain_queue=True,
                            cluster_unembedded=False,
                            limit_event_projections=500,
                            limit_person_projections=1000,
                            force_refresh_feed_scopes=True,
                            record_run=False,
                        )
                    )
                    emit_pipeline_stage_log(
                        "graph_maintenance",
                        "feed_refresh",
                        status="succeeded",
                        duration_ms=(time.perf_counter() - t_proj) * 1000.0,
                        stats=proj_stats,
                    )
                return {
                    "reference_sync": ref_stats,
                    "media_sync": media_stats,
                    "refresh_weights": weights_stats,
                    "deduplicate": dedup_stats,
                    "enrich_descriptions": enrich_stats,
                    "compute_similarities": sim_stats,
                    "find_duplicate_people": dup_stats,
                    "prune_empty_storylines": prune_stats,
                    "feed_refresh": proj_stats,
                }

            return await record_pipeline_run(
                session, "graph_maintenance", _op, retry_on_conflict=False
            )
    finally:
        await engine.dispose()


async def run_quality_backup_pipeline(
    *,
    database_url: str,
    data_dir: Path,
    quality_min_score: float = 75.0,
    prune_raw_days: float = 14.0,
    snapshot_format: DiskFormat = "parquet",
    snapshot_keep_latest: int = 10,
    skip_snapshot: bool = False,
) -> dict[str, Any]:
    """Pipeline 4 (daily): 13-check quality audit, Parquet compaction, & versioned DB snapshot."""
    engine = create_pipeline_engine(database_url)
    session_factory = create_pipeline_session_factory(engine)
    try:
        async with session_factory() as session:

            async def _op() -> dict[str, Any]:
                qc_report = await run_batch_stage(
                    session,
                    "quality_check",
                    parent_pipeline="quality_backup",
                    record_run=True,
                )
                with pipeline_log_context("quality_backup", stage="parquet_compact"):
                    t_c = time.perf_counter()
                    store = ParquetStore(data_dir)
                    compact_stats = store.compact()
                    pruned_raw = store.prune_raw_snapshots(max_age_days=prune_raw_days)
                    emit_pipeline_stage_log(
                        "quality_backup",
                        "parquet_compact",
                        status="succeeded",
                        duration_ms=(time.perf_counter() - t_c) * 1000.0,
                        stats={"raw_snapshots_pruned": pruned_raw},
                    )

                snap_info: dict[str, Any] = {"skipped": True}
                if not skip_snapshot:
                    with pipeline_log_context(
                        "quality_backup", stage="snapshot_export"
                    ):
                        t_s = time.perf_counter()
                        manifest = await export_db_snapshot(
                            database_url,
                            data_dir / "snapshots",
                            fmt=snapshot_format,
                            notes="Daily quality-backup snapshot",
                        )
                        pruned_snaps = prune_snapshots(
                            data_dir / "snapshots", keep_latest=snapshot_keep_latest
                        )
                        snap_info = {
                            "version": manifest.version,
                            "total_rows": manifest.total_rows,
                            "pruned_versions": pruned_snaps,
                        }
                        emit_pipeline_stage_log(
                            "quality_backup",
                            "snapshot_export",
                            status="succeeded",
                            duration_ms=(time.perf_counter() - t_s) * 1000.0,
                            stats=snap_info,
                        )

                return {
                    "overall_status": qc_report.get("overall_status"),
                    "overall_score": qc_report.get("overall_score"),
                    "passed_checks": qc_report.get("passed_checks"),
                    "failed_checks": qc_report.get("failed_checks"),
                    "quality_min_score": quality_min_score,
                    "compaction": compact_stats,
                    "raw_snapshots_pruned": pruned_raw,
                    "snapshot": snap_info,
                }

            return await record_pipeline_run(session, "quality_backup", _op)
    finally:
        await engine.dispose()
