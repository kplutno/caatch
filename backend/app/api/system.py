"""Read-only system health, weight policies, and Kubernetes batch pipeline telemetry API.

All compute-intensive batch pipelines run strictly out-of-band as Kubernetes CronJobs
inside the standalone `pipelines/` (`caatch-pipelines`) package. Zero async compute jobs
or `asyncio.create_task` background workers run inside the HTTP API process.
"""

import os
import uuid
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlmodel.ext.asyncio.session import AsyncSession

from app.database import get_session
from app.models.user import User
from app.services.db_resilience import (
    get_pipeline_catalog,
    get_pipeline_run,
    list_pipeline_runs,
    list_pipeline_runs_paginated,
)
from app.services.reference_store import list_weight_policies_from_db
from app.services.security import require_moderator_or_admin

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
async def get_weight_policies(
    session: Annotated[AsyncSession, Depends(get_session)],
):
    """Return per-(source_type, label, target_type) link weighting policies stored in CockroachDB."""
    return {"policies": await list_weight_policies_from_db(session)}


@router.get("/system/quality-reports")
async def get_quality_reports(
    session: Annotated[AsyncSession, Depends(get_session)],
    _actor: Annotated[User, Depends(require_moderator_or_admin)],
    limit: int = Query(default=15, ge=1, le=100),
):
    """Return historical quality evaluation reports written by the quality-check CronJob."""
    return {
        "items": await list_pipeline_runs(
            session, pipeline_name="quality_check", limit=limit
        )
    }


@router.get("/system/pipelines/catalog")
async def get_pipelines_catalog(
    session: Annotated[AsyncSession, Depends(get_session)],
    _actor: Annotated[User, Depends(require_moderator_or_admin)],
):
    """Return one summary tile per Kubernetes CronJob pipeline with latest status & Kibana log URL."""
    return {"items": await get_pipeline_catalog(session)}


@router.get("/system/pipelines/{pipeline_name}/runs")
async def get_pipeline_recent_runs(
    pipeline_name: str,
    session: Annotated[AsyncSession, Depends(get_session)],
    _actor: Annotated[User, Depends(require_moderator_or_admin)],
    limit: int = Query(default=5, ge=1, le=20),
):
    """On-demand last N runs (default 5) for a single pipeline, including error & Kibana log links."""
    runs = await list_pipeline_runs(
        session,
        pipeline_name=pipeline_name,
        limit=limit,
    )
    return {"pipeline_name": pipeline_name, "items": runs}


@router.get("/system/pipeline-runs")
async def get_pipeline_runs(
    session: Annotated[AsyncSession, Depends(get_session)],
    _actor: Annotated[User, Depends(require_moderator_or_admin)],
    pipeline_name: str | None = None,
    page: int = Query(default=1, ge=1),
    page_size: int | None = Query(default=None, ge=1, le=200),
    limit: int = Query(default=25, ge=1, le=200),
):
    """Return SQL-paginated audit history of Kubernetes batch pipeline executions."""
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
    _actor: Annotated[User, Depends(require_moderator_or_admin)],
):
    """Return status, timing, and summary for a single pipeline execution."""
    run = await get_pipeline_run(session, run_id)
    if run is None:
        raise HTTPException(status_code=404, detail="Pipeline run not found")
    return run
