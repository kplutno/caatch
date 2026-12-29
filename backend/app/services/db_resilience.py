"""CockroachDB serializable retry helpers and read-only PipelineRun catalog queries.

All batch pipeline execution & `PipelineRun` writes happen strictly inside `pipelines/`
(`caatch-pipelines` Kubernetes CronJobs). This module provides only lightweight DB
retry helpers and indexed read queries for the Admin Pipelines UI.
"""

import asyncio
import json
import math
import random
import uuid
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from typing import Any, TypeVar

from sqlalchemy import func
from sqlalchemy.exc import DBAPIError, OperationalError
from sqlmodel import col, select
from sqlmodel.ext.asyncio.session import AsyncSession

from app.models.resilience import PipelineRun
from app.observability import (
    build_kibana_pipeline_dashboard_url,
    build_kibana_pipeline_logs_url,
    log_db_retry,
)

T = TypeVar("T")

_RETRYABLE_MARKERS: tuple[str, ...] = (
    "40001",
    "serializationerror",
    "transactionretrywithprotorefresherror",
    "restart transaction",
    "retry_serializable",
    "abort_reason_pusher_aborted",
    "deadlock detected",
)


@dataclass(frozen=True)
class PipelineCatalogEntry:
    pipeline_name: str
    label: str
    description: str
    schedule: str = "Scheduled CronJob"
    k8s_cronjob: str | None = None
    execution_mode: str = "k8s_cronjob"
    trigger_endpoint: str | None = None
    trigger_method: str = "POST"


PIPELINE_CATALOG: tuple[PipelineCatalogEntry, ...] = (
    PipelineCatalogEntry(
        pipeline_name="projections",
        label="Nearline feed & mention projections",
        description="Drains dirty-work edits and refreshes homepage feed pages, person cards, admin overview, and grouped event mentions.",
        schedule="Every 2 min",
        k8s_cronjob="caatch-projections",
    ),
    PipelineCatalogEntry(
        pipeline_name="live_sync",
        label="Live news & Storyline sync",
        description="Streams GDELT and European/Polish RSS press, promotes publications, groups multilingual Storylines, and refreshes feeds.",
        schedule="Every 15 min",
        k8s_cronjob="caatch-live-sync",
    ),
    PipelineCatalogEntry(
        pipeline_name="graph_maintenance",
        label="Graph weights, curation & discovery",
        description="Syncs YAML reference configs, refreshes link weights, deduplicates entities, enriches bios, and discovers duplicate & similar people.",
        schedule="Every 6 hours",
        k8s_cronjob="caatch-graph-maintenance",
    ),
    PipelineCatalogEntry(
        pipeline_name="quality_backup",
        label="Quality audit & Parquet snapshot",
        description="Runs all 13 automated quality checks, compacts Parquet partitions, and exports a checksummed versioned database snapshot.",
        schedule="Daily 04:00 UTC",
        k8s_cronjob="caatch-quality-backup",
    ),
)

_CATALOG_BY_NAME: dict[str, PipelineCatalogEntry] = {
    entry.pipeline_name: entry for entry in PIPELINE_CATALOG
}


def is_retryable_db_error(exc: BaseException) -> bool:
    """Return True if `exc` is a CockroachDB/PostgreSQL transient serialization conflict."""
    if not isinstance(exc, (OperationalError, DBAPIError)):
        return False
    msg = str(exc).lower()
    if any(marker in msg for marker in _RETRYABLE_MARKERS):
        return True
    orig = getattr(exc, "orig", None)
    sqlstate = getattr(orig, "sqlstate", None) or getattr(orig, "pgcode", None)
    return str(sqlstate) in {"40001", "40P01"}


async def run_with_db_retry(
    session: AsyncSession,
    operation: Callable[[], Awaitable[T]],
    *,
    max_attempts: int = 5,
    base_delay_seconds: float = 0.15,
    max_delay_seconds: float = 3.0,
) -> T:
    """Execute an async DB operation with exponential backoff + jitter on SQLSTATE 40001."""
    for attempt in range(1, max(1, max_attempts) + 1):
        try:
            return await operation()
        except (OperationalError, DBAPIError) as exc:
            if not is_retryable_db_error(exc) or attempt >= max_attempts:
                raise
            await session.rollback()
            delay = min(max_delay_seconds, base_delay_seconds * (2 ** (attempt - 1)))
            wait_s = delay + random.uniform(0.0, delay * 0.35)
            log_db_retry(
                attempt=attempt,
                max_attempts=max_attempts,
                delay_seconds=wait_s,
                error=str(exc),
            )
            await asyncio.sleep(wait_s)
    raise RuntimeError("Exhausted DB retry attempts")  # pragma: no cover


def _serialize_pipeline_run(row: PipelineRun) -> dict[str, Any]:
    summary: Any = None
    if row.summary_json:
        try:
            summary = json.loads(row.summary_json)
        except json.JSONDecodeError:
            summary = row.summary_json
    return {
        "id": str(row.id),
        "pipeline_name": row.pipeline_name,
        "status": row.status,
        "started_at": row.started_at.isoformat(),
        "finished_at": row.finished_at.isoformat() if row.finished_at else None,
        "duration_ms": row.duration_ms,
        "summary": summary,
        "error_message": row.error_message,
        "error_traceback": row.error_traceback,
        "kibana_logs_url": build_kibana_pipeline_logs_url(
            run_id=str(row.id),
            pipeline_name=row.pipeline_name,
            started_at=row.started_at,
            finished_at=row.finished_at,
            status=row.status,
        ),
        "kibana_dashboard_url": build_kibana_pipeline_dashboard_url(
            run_id=str(row.id),
            pipeline_name=row.pipeline_name,
            started_at=row.started_at,
            finished_at=row.finished_at,
        ),
    }


async def get_pipeline_run(
    session: AsyncSession,
    run_id: uuid.UUID,
) -> dict[str, Any] | None:
    """Return a single persisted pipeline run by UUID, or None if not found."""
    row = await session.get(PipelineRun, run_id)
    if row is None:
        return None
    return _serialize_pipeline_run(row)


async def list_pipeline_runs(
    session: AsyncSession,
    *,
    pipeline_name: str | None = None,
    limit: int = 30,
) -> list[dict[str, Any]]:
    """Return recent persisted pipeline runs newest-first (bounded in SQL)."""
    stmt = select(PipelineRun)
    if pipeline_name:
        stmt = stmt.where(col(PipelineRun.pipeline_name) == pipeline_name)
    stmt = stmt.order_by(
        col(PipelineRun.started_at).desc(), col(PipelineRun.id).desc()
    ).limit(limit)
    rows = (await session.exec(stmt)).all()
    return [_serialize_pipeline_run(row) for row in rows]


async def list_pipeline_runs_paginated(
    session: AsyncSession,
    *,
    pipeline_name: str | None = None,
    page: int = 1,
    page_size: int = 15,
) -> dict[str, Any]:
    """Return SQL-paginated persisted pipeline runs newest-first."""
    stmt_count = select(func.count()).select_from(PipelineRun)
    stmt_rows = select(PipelineRun)
    if pipeline_name:
        cond = col(PipelineRun.pipeline_name) == pipeline_name
        stmt_count = stmt_count.where(cond)
        stmt_rows = stmt_rows.where(cond)

    total = int((await session.exec(stmt_count)).one())
    total_pages = max(1, math.ceil(total / page_size))
    rows = (
        await session.exec(
            stmt_rows.order_by(
                col(PipelineRun.started_at).desc(), col(PipelineRun.id).desc()
            )
            .offset((page - 1) * page_size)
            .limit(page_size)
        )
    ).all()
    return {
        "items": [_serialize_pipeline_run(row) for row in rows],
        "total": total,
        "page": page,
        "page_size": page_size,
        "total_pages": total_pages,
    }


async def get_pipeline_catalog(session: AsyncSession) -> list[dict[str, Any]]:
    """Return one summary tile per pipeline (latest run + count); history loads on demand."""
    agg_rows = (
        await session.exec(
            select(
                col(PipelineRun.pipeline_name),
                func.count(),
                func.max(col(PipelineRun.started_at)),
            ).group_by(col(PipelineRun.pipeline_name))
        )
    ).all()
    counts_by_name: dict[str, int] = {}
    extra_names: list[str] = []
    for pname, cnt, _max_ts in agg_rows:
        counts_by_name[str(pname)] = int(cnt)
        if str(pname) not in _CATALOG_BY_NAME:
            extra_names.append(str(pname))

    # Fetch only the latest 1 run per pipeline using a SQL window function
    ranked_subq = select(
        col(PipelineRun.id).label("rid"),
        func.row_number()
        .over(
            partition_by=col(PipelineRun.pipeline_name),
            order_by=(
                col(PipelineRun.started_at).desc(),
                col(PipelineRun.id).desc(),
            ),
        )
        .label("rn"),
    ).subquery()
    latest_ids = [
        r[0]
        for r in (
            await session.execute(
                select(ranked_subq.c.rid).where(ranked_subq.c.rn == 1)
            )
        ).all()
    ]
    latest_by_name: dict[str, dict[str, Any]] = {}
    if latest_ids:
        latest_rows = (
            await session.exec(
                select(PipelineRun).where(col(PipelineRun.id).in_(latest_ids))
            )
        ).all()
        for row in latest_rows:
            latest_by_name[row.pipeline_name] = _serialize_pipeline_run(row)

    ordered_entries: list[PipelineCatalogEntry] = [
        *PIPELINE_CATALOG,
        *(
            PipelineCatalogEntry(
                pipeline_name=pname,
                label=pname.replace("_", " ").capitalize(),
                description="Recorded background or ingestion pipeline.",
                trigger_endpoint=None,
            )
            for pname in sorted(extra_names)
        ),
    ]

    return [
        {
            "pipeline_name": entry.pipeline_name,
            "label": entry.label,
            "description": entry.description,
            "schedule": entry.schedule,
            "k8s_cronjob": entry.k8s_cronjob,
            "execution_mode": entry.execution_mode,
            "trigger_endpoint": entry.trigger_endpoint,
            "trigger_method": entry.trigger_method,
            "total_runs": counts_by_name.get(entry.pipeline_name, 0),
            "latest_run": latest_by_name.get(entry.pipeline_name),
        }
        for entry in ordered_entries
    ]
