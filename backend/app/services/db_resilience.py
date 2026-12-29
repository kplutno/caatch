"""CockroachDB serializable retry helpers & persistent PipelineRun execution tracking."""

import asyncio
import json
import math
import random
import time
import uuid
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from typing import Any, TypeVar

from sqlalchemy import func
from sqlalchemy.exc import DBAPIError, OperationalError
from sqlmodel import col, select
from sqlmodel.ext.asyncio.session import AsyncSession

from app.models.resilience import PipelineRun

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
            jitter = random.uniform(0.0, delay * 0.35)
            await asyncio.sleep(delay + jitter)
    raise RuntimeError("Exhausted DB retry attempts")  # pragma: no cover


async def create_pipeline_run(
    session: AsyncSession,
    pipeline_name: str,
) -> PipelineRun:
    """Create and commit a `running` PipelineRun record, returning it immediately."""
    run = PipelineRun(
        pipeline_name=pipeline_name,
        status="running",
        started_at=datetime.now(UTC).replace(tzinfo=None),
    )
    session.add(run)
    await session.commit()
    await session.refresh(run)
    return run


async def record_pipeline_run(
    session: AsyncSession,
    pipeline_name: str,
    operation: Callable[[], Awaitable[dict[str, Any]]],
    *,
    retry_on_conflict: bool = True,
    existing_run_id: uuid.UUID | None = None,
    suppress_errors: bool = False,
) -> dict[str, Any]:
    """Run a pipeline with optional CockroachDB retry and persist a `PipelineRun` audit row."""
    t0 = time.perf_counter()
    if existing_run_id is not None:
        run_id = existing_run_id
    else:
        run = await create_pipeline_run(session, pipeline_name)
        run_id = run.id

    try:
        if retry_on_conflict:
            result = await run_with_db_retry(session, operation)
        else:
            result = await operation()
        duration_ms = round((time.perf_counter() - t0) * 1000.0, 2)

        async def _mark_succeeded() -> None:
            persisted = await session.get(PipelineRun, run_id)
            if persisted is not None:
                persisted.status = "succeeded"
                persisted.finished_at = datetime.now(UTC).replace(tzinfo=None)
                persisted.duration_ms = duration_ms
                persisted.summary_json = json.dumps(result, default=str)[:8000]
                session.add(persisted)
                await session.commit()

        await run_with_db_retry(session, _mark_succeeded)
        return result
    except Exception as exc:
        await session.rollback()
        duration_ms = round((time.perf_counter() - t0) * 1000.0, 2)
        err_text = f"{type(exc).__name__}: {exc}"[:2000]

        async def _mark_failed() -> None:
            persisted = await session.get(PipelineRun, run_id)
            if persisted is not None:
                persisted.status = "failed"
                persisted.finished_at = datetime.now(UTC).replace(tzinfo=None)
                persisted.duration_ms = duration_ms
                persisted.error_message = err_text
                session.add(persisted)
                await session.commit()

        await run_with_db_retry(session, _mark_failed)
        if suppress_errors:
            return {"status": "failed", "error": err_text}
        raise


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
    """Return recent persisted pipeline runs newest-first."""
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
