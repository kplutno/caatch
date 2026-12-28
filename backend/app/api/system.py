import os
from dataclasses import asdict
from typing import Annotated

from fastapi import APIRouter, Depends, Query
from sqlmodel.ext.asyncio.session import AsyncSession

from app.database import get_session
from app.models.connection import ConnectionLabel
from app.models.entity import EntityType
from app.observability import log_pipeline_event
from app.services.dedup_pipeline import run_deduplication_pipeline
from app.services.enrichment_pipeline import run_description_enrichment_pipeline
from app.services.freshness import list_weight_policies
from app.services.publication_engine import promote_sources_to_publications
from app.services.similarity_pipeline import run_people_similarity_pipeline
from app.services.weight_pipeline import run_link_weight_pipeline

router = APIRouter(prefix="/api")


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
    batch_size: int = Query(default=5000, ge=100, le=20000),
):
    """Run the batched link weight calculation pipeline and roll up entity scores."""
    stats = await run_link_weight_pipeline(
        session,
        stale_after_hours=stale_after_hours,
        label=label,
        batch_size=batch_size,
    )
    payload = asdict(stats)
    log_pipeline_event("refresh_weights", stats=payload)
    return payload


@router.post("/system/recompute-scores")
async def recompute_scores(
    session: Annotated[AsyncSession, Depends(get_session)],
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
    stats = await run_deduplication_pipeline(
        session,
        entity_types=[entity_type] if entity_type is not None else None,
        min_similarity=min_similarity,
        dry_run=dry_run,
        max_merges=max_merges,
    )
    payload = asdict(stats)
    log_pipeline_event("deduplicate", stats=payload)
    return payload


@router.post("/system/compute-similarities")
async def compute_people_similarities(
    session: Annotated[AsyncSession, Depends(get_session)],
    top_k: int = Query(default=15, ge=1, le=50),
    min_score: float = Query(default=0.10, ge=0.0, le=1.0),
):
    """Run the hybrid 128-dim people vector & Top-K similarity pipeline."""
    stats = await run_people_similarity_pipeline(
        session,
        top_k=top_k,
        min_score=min_score,
    )
    payload = asdict(stats)
    log_pipeline_event("compute_similarities", stats=payload)
    return payload


@router.post("/system/promote-publications")
async def promote_publications(
    session: Annotated[AsyncSession, Depends(get_session)],
    limit: int = Query(default=5000, ge=1, le=50000),
):
    """Promote existing news/reference provenance records into `Publication` entities + MENTIONS."""
    stats = await promote_sources_to_publications(session, limit=limit)
    payload = asdict(stats)
    log_pipeline_event("promote_publications", stats=payload)
    return payload


@router.post("/system/enrich-descriptions")
async def enrich_descriptions(
    session: Annotated[AsyncSession, Depends(get_session)],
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
    stats = await run_description_enrichment_pipeline(
        session,
        entity_types=[entity_type] if entity_type is not None else None,
        limit=limit,
        clear_unresolved_placeholders=clear_placeholders,
    )
    payload = asdict(stats)
    log_pipeline_event("enrich_descriptions", stats=payload)
    return payload
