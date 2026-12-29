"""Standalone headless Kubernetes CronJob batch runner for Caatch data pipelines.

All compute-intensive pipelines execute strictly out-of-band in isolated Kubernetes
CronJob containers (`python -m app.batch_jobs <job_name>`) directly against
`DATABASE_URL`. Zero heavy compute or `asyncio.create_task` background jobs ever
run inside the FastAPI HTTP serving pods.
"""

from __future__ import annotations

import argparse
import asyncio
import json
import sys
from dataclasses import asdict
from typing import Any

from sqlmodel.ext.asyncio.session import AsyncSession

from app.database import async_session_factory, engine
from app.models.entity import EntityType
from app.observability import configure_logging, log_quality_metrics
from app.services.db_resilience import record_pipeline_run
from app.services.dedup_pipeline import run_deduplication_pipeline
from app.services.enrichment_pipeline import run_description_enrichment_pipeline
from app.services.event_clustering_pipeline import cluster_publications_into_events
from app.services.media_registry import (
    apply_media_ratings_to_publications,
    seed_default_media_outlets,
)
from app.services.publication_engine import promote_sources_to_publications
from app.services.quality_pipeline import run_quality_evaluation_pipeline
from app.services.similarity_pipeline import run_people_similarity_pipeline
from app.services.weight_pipeline import run_link_weight_pipeline

BATCH_JOBS: tuple[str, ...] = (
    "refresh_weights",
    "deduplicate",
    "compute_similarities",
    "promote_publications",
    "enrich_descriptions",
    "quality_check",
    "media_enrichment",
    "cluster_events",
)


async def run_batch_job(
    session: AsyncSession,
    job_name: str,
    *,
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
    lookback_hours: float = 72.0,
    only_unembedded: bool = True,
) -> dict[str, Any]:
    """Execute one batch pipeline inside `record_pipeline_run` (persists audit + ELK logs)."""
    if job_name == "refresh_weights":

        async def _op_weights() -> dict[str, Any]:
            return asdict(
                await run_link_weight_pipeline(
                    session,
                    stale_after_hours=stale_after_hours,
                    batch_size=batch_size,
                )
            )

        return await record_pipeline_run(session, "refresh_weights", _op_weights)

    if job_name == "deduplicate":

        async def _op_dedup() -> dict[str, Any]:
            return asdict(
                await run_deduplication_pipeline(
                    session,
                    entity_types=[entity_type] if entity_type is not None else None,
                    min_similarity=min_similarity,
                    dry_run=dry_run,
                    max_merges=max_merges,
                )
            )

        return await record_pipeline_run(session, "deduplicate", _op_dedup)

    if job_name == "compute_similarities":

        async def _op_sim() -> dict[str, Any]:
            return asdict(
                await run_people_similarity_pipeline(
                    session,
                    top_k=top_k,
                    min_score=min_score,
                )
            )

        return await record_pipeline_run(session, "compute_similarities", _op_sim)

    if job_name == "promote_publications":

        async def _op_promo() -> dict[str, Any]:
            return asdict(await promote_sources_to_publications(session, limit=limit))

        return await record_pipeline_run(session, "promote_publications", _op_promo)

    if job_name == "enrich_descriptions":

        async def _op_enrich() -> dict[str, Any]:
            return asdict(
                await run_description_enrichment_pipeline(
                    session,
                    entity_types=[entity_type] if entity_type is not None else None,
                    limit=limit,
                    clear_unresolved_placeholders=clear_placeholders,
                )
            )

        return await record_pipeline_run(session, "enrich_descriptions", _op_enrich)

    if job_name == "quality_check":

        async def _op_qc() -> dict[str, Any]:
            report = await run_quality_evaluation_pipeline(session)
            return report.to_dict()

        payload = await record_pipeline_run(session, "quality_check", _op_qc)
        log_quality_metrics(payload)
        return payload

    if job_name == "media_enrichment":

        async def _op_media() -> dict[str, Any]:
            seed_stats = await seed_default_media_outlets(session)
            apply_stats = await apply_media_ratings_to_publications(
                session, sync_discovered=True
            )
            return {**seed_stats, **apply_stats}

        return await record_pipeline_run(session, "media_enrichment", _op_media)

    if job_name == "cluster_events":

        async def _op_cluster() -> dict[str, Any]:
            return asdict(
                await cluster_publications_into_events(
                    session,
                    lookback_hours=lookback_hours,
                    min_similarity=min_similarity,
                    max_publications=limit,
                    only_unembedded=only_unembedded,
                )
            )

        return await record_pipeline_run(session, "cluster_events", _op_cluster)

    raise ValueError(
        f"Unknown batch job {job_name!r}. Choose from: {', '.join(BATCH_JOBS)}"
    )


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python -m app.batch_jobs",
        description="Run a Caatch compute pipeline as a headless Kubernetes batch Job/CronJob.",
    )
    parser.add_argument("job", choices=list(BATCH_JOBS), help="Batch job to execute.")
    parser.add_argument("--stale-after-hours", type=float, default=None)
    parser.add_argument("--batch-size", type=int, default=500)
    parser.add_argument("--entity-type", type=str, default=None)
    parser.add_argument("--min-similarity", type=float, default=0.84)
    parser.add_argument("--dry-run", action="store_true")
    parser.add_argument("--max-merges", type=int, default=500)
    parser.add_argument("--top-k", type=int, default=15)
    parser.add_argument("--min-score", type=float, default=0.10)
    parser.add_argument("--quality-min-score", type=float, default=75.0)
    parser.add_argument("--fail-on-error", action="store_true")
    parser.add_argument("--limit", type=int, default=400)
    parser.add_argument("--keep-placeholders", action="store_true")
    parser.add_argument("--lookback-hours", type=float, default=72.0)
    parser.add_argument("--all-publications", action="store_true")
    return parser


async def _main_async(args: argparse.Namespace) -> int:
    configure_logging()
    ent_type = EntityType(args.entity_type) if args.entity_type else None
    try:
        async with async_session_factory() as session:
            result = await run_batch_job(
                session,
                args.job,
                stale_after_hours=args.stale_after_hours,
                batch_size=args.batch_size,
                entity_type=ent_type,
                min_similarity=args.min_similarity,
                dry_run=args.dry_run,
                max_merges=args.max_merges,
                top_k=args.top_k,
                min_score=args.min_score,
                limit=args.limit,
                clear_placeholders=not args.keep_placeholders,
                lookback_hours=args.lookback_hours,
                only_unembedded=not args.all_publications,
            )
    finally:
        await engine.dispose()

    print(json.dumps(result, default=str, ensure_ascii=False), flush=True)

    if args.job == "quality_check" and args.fail_on_error:
        status = str(result.get("overall_status") or "")
        score = float(result.get("overall_score") or 0.0)
        if status == "fail" or score < float(args.quality_min_score):
            return 2
    return 0


def main(argv: list[str] | None = None) -> int:
    args = _build_parser().parse_args(argv)
    return asyncio.run(_main_async(args))


if __name__ == "__main__":
    sys.exit(main())
