import asyncio
import os
import uuid
from dataclasses import asdict
from typing import Annotated, Literal

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy.engine import Engine
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker
from sqlmodel.ext.asyncio.session import AsyncSession

from app.database import get_session
from app.models.connection import ConnectionLabel
from app.models.entity import EntityType
from app.models.user import User
from app.observability import log_pipeline_event, log_quality_metrics
from app.services.db_resilience import (
    create_pipeline_run,
    get_pipeline_run,
    list_pipeline_runs,
    list_pipeline_runs_paginated,
    record_pipeline_run,
)
from app.services.dedup_pipeline import run_deduplication_pipeline
from app.services.enrichment_pipeline import run_description_enrichment_pipeline
from app.services.event_clustering_pipeline import cluster_publications_into_events
from app.services.freshness import list_weight_policies
from app.services.publication_engine import promote_sources_to_publications
from app.services.quality_pipeline import run_quality_evaluation_pipeline
from app.services.security import require_admin, require_moderator_or_admin
from app.services.similarity_pipeline import run_people_similarity_pipeline
from app.services.weight_pipeline import run_link_weight_pipeline

router = APIRouter(prefix="/api")

_BACKGROUND_TASKS: set[asyncio.Task[object]] = set()

AsyncPipelineName = Literal[
    "refresh_weights",
    "deduplicate",
    "compute_similarities",
    "promote_publications",
    "enrich_descriptions",
    "quality_check",
    "cluster_events",
]


@router.get("/health")
async def health():
    return {
        "status": "healthy",
        "service": "backend",
        "build_tag": os.getenv("IMAGE_TAG", "local-dev"),
    }


@router.get("/greet")
async def greet(name: str = "World"):
    return {"message": f"Hello, {name}! Welcome to Caatch."}


@router.get("/system/weight-policies")
async def get_weight_policies():
    """Return configured per-(source_type, label, target_type) link weighting policies."""
    return {"policies": list_weight_policies()}


@router.post("/system/refresh-weights")
async def refresh_link_weights(
    session: Annotated[AsyncSession, Depends(get_session)],
    _admin: Annotated[User | None, Depends(require_admin)],
    stale_after_hours: Annotated[
        float | None,
        Query(
            ge=0.0,
            description="Only refresh links updated more than N hours ago (omit for full refresh)",
        ),
    ] = None,
    label: Annotated[
        ConnectionLabel | None,
        Query(description="Optional connection label filter"),
    ] = None,
    batch_size: int = Query(default=500, ge=100, le=5000),
):
    """Run the batched link weight calculation pipeline and roll up entity scores."""
    payload = await record_pipeline_run(
        session,
        "refresh_weights",
        lambda: _run_weights(session, stale_after_hours, label, batch_size),
    )
    log_pipeline_event("refresh_weights", stats=payload)
    return payload


async def _run_weights(
    session: AsyncSession,
    stale_after_hours: float | None,
    label: ConnectionLabel | None,
    batch_size: int,
) -> dict[str, object]:
    stats = await run_link_weight_pipeline(
        session,
        stale_after_hours=stale_after_hours,
        label=label,
        batch_size=batch_size,
    )
    return asdict(stats)


@router.post("/system/recompute-scores")
async def recompute_scores(
    session: Annotated[AsyncSession, Depends(get_session)],
    _admin: Annotated[User | None, Depends(require_admin)],
):
    """Backward-compatible alias that runs the full link weight & score pipeline."""
    stats = await run_link_weight_pipeline(session)
    return {
        "updated_entities": stats.entities_updated,
        **asdict(stats),
    }


@router.post("/system/deduplicate")
async def deduplicate_entities(
    session: Annotated[AsyncSession, Depends(get_session)],
    _admin: Annotated[User | None, Depends(require_admin)],
    entity_type: Annotated[
        EntityType | None,
        Query(description="Optional entity type to deduplicate (omit for all types)"),
    ] = None,
    min_similarity: float = Query(default=0.84, ge=0.5, le=1.0),
    dry_run: bool = Query(
        default=False, description="Preview candidate merges without modifying DB"
    ),
    max_merges: int = Query(default=500, ge=1, le=5000),
):
    """Run smart context-aware deduplication across entities, relinking edges & sources."""

    async def _run() -> dict[str, object]:
        stats = await run_deduplication_pipeline(
            session,
            entity_types=[entity_type] if entity_type is not None else None,
            min_similarity=min_similarity,
            dry_run=dry_run,
            max_merges=max_merges,
        )
        return asdict(stats)

    payload = await record_pipeline_run(session, "deduplicate", _run)
    log_pipeline_event("deduplicate", stats=payload)
    return payload


@router.post("/system/compute-similarities")
async def compute_people_similarities(
    session: Annotated[AsyncSession, Depends(get_session)],
    _admin: Annotated[User | None, Depends(require_admin)],
    top_k: int = Query(default=15, ge=1, le=50),
    min_score: float = Query(default=0.10, ge=0.0, le=1.0),
):
    """Run the hybrid 128-dim people vector & Top-K similarity pipeline."""

    async def _run() -> dict[str, object]:
        stats = await run_people_similarity_pipeline(
            session,
            top_k=top_k,
            min_score=min_score,
        )
        return asdict(stats)

    payload = await record_pipeline_run(session, "compute_similarities", _run)
    log_pipeline_event("compute_similarities", stats=payload)
    return payload


@router.post("/system/promote-publications")
async def promote_publications(
    session: Annotated[AsyncSession, Depends(get_session)],
    _admin: Annotated[User | None, Depends(require_admin)],
    limit: int = Query(default=5000, ge=1, le=50000),
):
    """Promote existing news/reference provenance records into `Publication` entities + MENTIONS."""

    async def _run() -> dict[str, object]:
        stats = await promote_sources_to_publications(session, limit=limit)
        return asdict(stats)

    payload = await record_pipeline_run(session, "promote_publications", _run)
    log_pipeline_event("promote_publications", stats=payload)
    return payload


@router.post("/system/cluster-events")
async def cluster_events(
    session: Annotated[AsyncSession, Depends(get_session)],
    _admin: Annotated[User | None, Depends(require_admin)],
    lookback_hours: float = Query(default=72.0, gt=0.0, le=720.0),
    min_similarity: float = Query(default=0.62, ge=0.35, le=0.98),
    max_publications: int = Query(default=2000, ge=1, le=20000),
    only_unembedded: bool = Query(default=True),
):
    """Embed active/new publications and group related articles onto matching Events."""

    async def _run() -> dict[str, object]:
        stats = await cluster_publications_into_events(
            session,
            lookback_hours=lookback_hours,
            min_similarity=min_similarity,
            max_publications=max_publications,
            only_unembedded=only_unembedded,
        )
        return asdict(stats)

    payload = await record_pipeline_run(session, "cluster_events", _run)
    log_pipeline_event("cluster_events", stats=payload)
    return payload


@router.post("/system/enrich-descriptions")
async def enrich_descriptions(
    session: Annotated[AsyncSession, Depends(get_session)],
    _admin: Annotated[User | None, Depends(require_admin)],
    entity_type: Annotated[
        EntityType | None,
        Query(
            description="Optional entity type to enrich (defaults to person & organization)"
        ),
    ] = None,
    limit: int = Query(default=400, ge=1, le=2000),
    clear_placeholders: bool = Query(
        default=True,
        description="Clear unresolved GDELT placeholder text to NULL when no Wikipedia bio exists",
    ),
):
    """Replace missing or placeholder GDELT descriptions with real Wikipedia biographies."""

    async def _run() -> dict[str, object]:
        stats = await run_description_enrichment_pipeline(
            session,
            entity_types=[entity_type] if entity_type is not None else None,
            limit=limit,
            clear_unresolved_placeholders=clear_placeholders,
        )
        return asdict(stats)

    payload = await record_pipeline_run(session, "enrich_descriptions", _run)
    log_pipeline_event("enrich_descriptions", stats=payload)
    return payload


@router.post("/system/quality-check")
async def run_quality_check(
    session: Annotated[AsyncSession, Depends(get_session)],
    _admin: Annotated[User | None, Depends(require_admin)],
):
    """Run all 13 automated data quality & golden-link verification checks."""

    async def _run() -> dict[str, object]:
        report = await run_quality_evaluation_pipeline(session)
        return report.to_dict()

    payload = await record_pipeline_run(session, "quality_check", _run)
    log_pipeline_event("quality_check", stats=payload)
    log_quality_metrics(payload)
    return payload


@router.get("/system/quality-reports")
async def get_quality_reports(
    session: Annotated[AsyncSession, Depends(get_session)],
    _actor: Annotated[User | None, Depends(require_moderator_or_admin)],
    limit: int = Query(default=15, ge=1, le=100),
):
    """Return historical quality evaluation reports stored in `pipeline_run`."""
    return {
        "items": await list_pipeline_runs(
            session, pipeline_name="quality_check", limit=limit
        )
    }


@router.get("/system/pipeline-runs")
async def get_pipeline_runs(
    session: Annotated[AsyncSession, Depends(get_session)],
    _actor: Annotated[User | None, Depends(require_moderator_or_admin)],
    pipeline_name: str | None = None,
    page: int = Query(default=1, ge=1),
    page_size: int | None = Query(default=None, ge=1, le=200),
    limit: int = Query(default=25, ge=1, le=200),
):
    """Return SQL-paginated audit history of backend pipeline executions."""
    effective_page_size = page_size if page_size is not None else limit
    return await list_pipeline_runs_paginated(
        session,
        pipeline_name=pipeline_name,
        page=page,
        page_size=effective_page_size,
    )


@router.get("/system/pipeline-runs/{run_id}")
async def get_pipeline_run_by_id(
    run_id: uuid.UUID,
    session: Annotated[AsyncSession, Depends(get_session)],
    _actor: Annotated[User | None, Depends(require_moderator_or_admin)],
):
    """Return status, timing, and summary for a single pipeline execution."""
    run = await get_pipeline_run(session, run_id)
    if run is None:
        raise HTTPException(status_code=404, detail="Pipeline run not found")
    return run


@router.post("/system/jobs/{pipeline_name}", status_code=202)
async def launch_async_pipeline_job(
    pipeline_name: AsyncPipelineName,
    session: Annotated[AsyncSession, Depends(get_session)],
    _admin: Annotated[User | None, Depends(require_admin)],
    limit: int = Query(default=400, ge=1, le=50000),
    max_merges: int = Query(default=1000, ge=1, le=5000),
    batch_size: int = Query(default=500, ge=100, le=5000),
    stale_after_hours: float | None = Query(default=None, ge=0.0),
):
    """Launch a heavy backend pipeline asynchronously (returns 202 + pollable run_id).

    Prevents HTTP/ingress idle timeouts when processing 100k+ entities/links.
    """
    run = await create_pipeline_run(session, pipeline_name)
    run_id = run.id
    bind = session.get_bind()
    sync_engine = bind if isinstance(bind, Engine) else bind.engine
    async_bind = AsyncEngine(sync_engine)
    job_session_factory = async_sessionmaker(
        async_bind,
        class_=AsyncSession,
        expire_on_commit=False,
    )

    async def _worker() -> None:
        async with job_session_factory() as job_session:

            async def _execute() -> dict[str, object]:
                if pipeline_name == "refresh_weights":
                    return asdict(
                        await run_link_weight_pipeline(
                            job_session,
                            stale_after_hours=stale_after_hours,
                            batch_size=batch_size,
                        )
                    )
                if pipeline_name == "deduplicate":
                    return asdict(
                        await run_deduplication_pipeline(
                            job_session, dry_run=False, max_merges=max_merges
                        )
                    )
                if pipeline_name == "compute_similarities":
                    return asdict(await run_people_similarity_pipeline(job_session))
                if pipeline_name == "promote_publications":
                    return asdict(
                        await promote_sources_to_publications(job_session, limit=limit)
                    )
                if pipeline_name == "quality_check":
                    return (
                        await run_quality_evaluation_pipeline(job_session)
                    ).to_dict()
                if pipeline_name == "cluster_events":
                    return asdict(
                        await cluster_publications_into_events(
                            job_session,
                            max_publications=limit,
                        )
                    )
                return asdict(
                    await run_description_enrichment_pipeline(job_session, limit=limit)
                )

            payload = await record_pipeline_run(
                job_session,
                pipeline_name,
                _execute,
                existing_run_id=run_id,
                suppress_errors=True,
            )
            log_pipeline_event(pipeline_name, stats=payload)

    task = asyncio.create_task(_worker())
    _BACKGROUND_TASKS.add(task)
    task.add_done_callback(_BACKGROUND_TASKS.discard)

    return {
        "run_id": str(run_id),
        "pipeline_name": pipeline_name,
        "status": "running",
        "poll_url": f"/api/system/pipeline-runs/{run_id}",
    }
