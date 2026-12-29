"""Tests for CockroachDB retry resilience, PipelineRun read telemetry, and zero in-API compute jobs."""

import json
from datetime import UTC, datetime

import pytest
from httpx import AsyncClient
from sqlalchemy.exc import OperationalError
from sqlmodel.ext.asyncio.session import AsyncSession

from app.models.resilience import PipelineRun
from app.services.db_resilience import (
    is_retryable_db_error,
    run_with_db_retry,
)


@pytest.mark.asyncio
async def test_run_with_db_retry_recovers_from_cockroach_serialization_error(
    db_session: AsyncSession,
) -> None:
    attempts = 0

    class _FakeOrig(Exception):
        sqlstate = "40001"

    async def _flaky() -> str:
        nonlocal attempts
        attempts += 1
        if attempts < 3:
            raise OperationalError(
                "UPDATE entity ...",
                {},
                _FakeOrig("TransactionRetryWithProtoRefreshError: restart transaction"),
            )
        return "recovered"

    assert is_retryable_db_error(
        OperationalError("SELECT 1", {}, _FakeOrig("restart transaction"))
    )
    res = await run_with_db_retry(
        db_session,
        _flaky,
        max_attempts=4,
        base_delay_seconds=0.001,
        max_delay_seconds=0.005,
    )
    assert res == "recovered"
    assert attempts == 3


@pytest.mark.asyncio
async def test_api_has_no_async_compute_jobs_and_serves_4_pipeline_catalog(
    client: AsyncClient,
    db_session: AsyncSession,
) -> None:
    # No in-API async or heavy compute endpoints remain exposed
    for removed_path in (
        "/api/system/jobs/refresh_weights",
        "/api/system/refresh-weights",
        "/api/system/deduplicate",
        "/api/system/quality-check",
        "/api/admin/duplicate-people/scan",
        "/api/admin/media-outlets/seed",
    ):
        resp = await client.post(removed_path)
        assert resp.status_code in {404, 405}, (
            f"Expected {removed_path} to be removed from API, got {resp.status_code}"
        )

    # Simulate a CronJob run persisted by `caatch-pipelines` and read it via read-only API
    now = datetime.now(UTC).replace(tzinfo=None)
    run = PipelineRun(
        pipeline_name="projections",
        status="succeeded",
        started_at=now,
        finished_at=now,
        duration_ms=42.5,
        summary_json=json.dumps({"rows_refreshed": 600}),
    )
    db_session.add(run)
    await db_session.commit()

    cat = (await client.get("/api/system/pipelines/catalog")).json()["items"]
    names = [c["pipeline_name"] for c in cat]
    assert names == [
        "projections",
        "live_sync",
        "graph_maintenance",
        "quality_backup",
    ]
    assert all(c["trigger_endpoint"] is None for c in cat)

    runs = (
        await client.get("/api/system/pipeline-runs?pipeline_name=projections")
    ).json()["items"]
    assert len(runs) == 1
    assert runs[0]["status"] == "succeeded"
    assert runs[0]["summary"]["rows_refreshed"] == 600

    detail = (await client.get(f"/api/system/pipeline-runs/{runs[0]['id']}")).json()
    assert detail["id"] == runs[0]["id"]
    assert detail["status"] == "succeeded"
