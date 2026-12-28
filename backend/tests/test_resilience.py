"""Tests for Round 1 resilience: CockroachDB retry, EntityAlias redirects, NER junk purge, PipelineRun."""

import uuid

import pytest
from httpx import AsyncClient
from sqlalchemy.exc import OperationalError
from sqlmodel import select
from sqlmodel.ext.asyncio.session import AsyncSession

from app.models.resilience import EntityAlias
from app.services.db_resilience import is_retryable_db_error, run_with_db_retry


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
async def test_dedup_records_entity_alias_purges_junk_and_logs_pipeline_run(
    client: AsyncClient,
    db_session: AsyncSession,
) -> None:
    # 1. True duplicate pair -> loser UUID should be recorded in entity_alias
    canonical = (
        await client.post(
            "/api/persons",
            json={
                "name": "Donald Tusk",
                "external_id": "Q44761",
                "country_code": "PL",
            },
        )
    ).json()
    duplicate = (
        await client.post(
            "/api/persons",
            json={
                "name": "Donald F. Tusk",
                "external_id": "gdelt_person:donald_f_tusk",
                "country_code": "PL",
            },
        )
    ).json()

    # 2. GDELT NER leading-article & repeated-token junk persons
    junk_1 = (
        await client.post(
            "/api/persons",
            json={
                "name": "A Christmas Carol",
                "external_id": "gdelt_person:a christmas carol",
            },
        )
    ).json()
    junk_2 = (
        await client.post(
            "/api/persons",
            json={
                "name": "A Boris A Boris",
                "external_id": "gdelt_person:a boris a boris",
            },
        )
    ).json()

    resp = await client.post("/api/system/deduplicate?dry_run=false")
    assert resp.status_code == 200
    stats = resp.json()
    assert stats["entities_merged"] == 1
    assert stats["misclassified_repaired"] == 2

    # Junk persons deleted
    assert (await client.get(f"/api/persons/{junk_1['id']}")).status_code == 404
    assert (await client.get(f"/api/persons/{junk_2['id']}")).status_code == 404

    # EntityAlias recorded permanently for duplicate -> canonical
    alias = await db_session.get(EntityAlias, uuid.UUID(duplicate["id"]))
    assert alias is not None
    assert alias.canonical_id == uuid.UUID(canonical["id"])
    assert alias.entity_type == "person"

    # PipelineRun audit log persisted and queryable via API
    runs_resp = await client.get("/api/system/pipeline-runs?pipeline_name=deduplicate")
    assert runs_resp.status_code == 200
    items = runs_resp.json()["items"]
    assert len(items) >= 1
    assert items[0]["status"] == "succeeded"
    assert items[0]["summary"]["entities_merged"] == 1

    all_aliases = (await db_session.exec(select(EntityAlias))).all()
    assert len(all_aliases) == 1

    # Single run lookup by ID
    run_id = items[0]["id"]
    detail_resp = await client.get(f"/api/system/pipeline-runs/{run_id}")
    assert detail_resp.status_code == 200
    assert detail_resp.json()["id"] == run_id
    assert detail_resp.json()["status"] == "succeeded"


@pytest.mark.asyncio
async def test_async_pipeline_job_endpoint_runs_and_persists_status(
    client: AsyncClient,
) -> None:
    import asyncio

    resp = await client.post("/api/system/jobs/refresh_weights")
    assert resp.status_code == 202
    body = resp.json()
    assert body["pipeline_name"] == "refresh_weights"
    assert body["status"] == "running"
    poll_url = body["poll_url"]

    # Wait briefly for in-memory SQLite async job to complete
    final = None
    for _ in range(40):
        poll = await client.get(poll_url)
        assert poll.status_code == 200
        final = poll.json()
        if final["status"] in {"succeeded", "failed"}:
            break
        await asyncio.sleep(0.02)

    assert final is not None
    assert final["status"] == "succeeded"
    assert final["summary"]["mode"] == "full"
