"""High-signal tests for ingestion filter edge cases, retry backoff, and non-blocking ECS logging."""

import json
import logging
import queue

import pytest

from caatch_pipelines.filters import IngestionFilterConfig
from caatch_pipelines.logging_utils import (
    PipelineECSJsonFormatter,
    _NonBlockingQueueHandler,
    pipeline_log_context,
)
from caatch_pipelines.retry import RetryPolicy, retry_async


def test_ingestion_filter_scopes_exclusions_regions_and_custom_scopes() -> None:
    flt = IngestionFilterConfig(
        scopes=["EU"],
        exclude_countries=["HU"],
        regions=["Masovia"],
        cities=["Warsaw"],
        start_year=2020,
        end_year=2026,
    )
    resolved = flt.resolve()
    assert "PL" in resolved.country_iso2
    assert "HU" not in resolved.country_iso2
    assert resolved.matches_country(iso2="PL")
    assert resolved.matches_country(iso3="POL")
    assert not resolved.matches_country(iso2="HU")
    assert resolved.matches_location(country_code="PL", region="Masovia", city="Warsaw")
    assert not resolved.matches_location(
        country_code="HU", region="Budapest", city="Budapest"
    )
    assert not resolved.matches_location(
        country_code="PL", region="Lesser Poland", city="Krakow"
    )
    assert resolved.fingerprint() == flt.resolve().fingerprint()
    summary = resolved.summary()
    assert "EU" in summary and "warsaw" in summary and "masovia" in summary

    custom = IngestionFilterConfig(
        scopes=["VISEGRAD"],
        custom_scopes={"VISEGRAD": ["PL", "CZ", "SK", "HU"]},
    ).resolve()
    assert custom.country_iso2 == {"PL", "CZ", "SK", "HU"}

    world_minus_us = IngestionFilterConfig(
        scopes=["WORLD"], exclude_countries=["US"]
    ).resolve()
    assert "US" not in world_minus_us.country_iso2
    assert "PL" in world_minus_us.country_iso2

    with pytest.raises(ValueError, match="Unknown scope"):
        IngestionFilterConfig(scopes=["NOT_A_REAL_SCOPE"]).resolve()


@pytest.mark.asyncio
async def test_retry_async_recovers_from_transient_errors() -> None:
    attempts = {"count": 0}

    async def _flaky() -> str:
        attempts["count"] += 1
        if attempts["count"] < 2:
            raise RuntimeError("transient network blip")
        return "ok"

    policy = RetryPolicy(
        max_attempts=3, base_delay_seconds=0.001, max_delay_seconds=0.002
    )
    assert await retry_async(_flaky, policy=policy, retry_on=(RuntimeError,)) == "ok"
    assert attempts["count"] == 2


def test_non_blocking_pipeline_ecs_formatter_attaches_run_and_stage_context() -> None:
    formatter = PipelineECSJsonFormatter(service_name="pipelines")
    with pipeline_log_context(
        "graph_maintenance", run_id="run-xyz-42", stage="deduplicate"
    ):
        rec = logging.LogRecord(
            name="caatch_pipelines.orchestrator",
            level=logging.INFO,
            pathname="orchestrator.py",
            lineno=1,
            msg="Stage deduplicate starting",
            args=(),
            exc_info=None,
        )
        parsed = json.loads(formatter.format(rec))
    assert parsed["service"]["name"] == "pipelines"
    assert parsed["pipeline"]["name"] == "graph_maintenance"
    assert parsed["pipeline"]["run_id"] == "run-xyz-42"
    assert parsed["pipeline"]["stage"] == "deduplicate"

    q: queue.Queue[logging.LogRecord] = queue.Queue(maxsize=2)
    qh = _NonBlockingQueueHandler(q)
    for i in range(4):
        qh.emit(
            logging.LogRecord(
                name="caatch_pipelines.test",
                level=logging.INFO,
                pathname="t.py",
                lineno=1,
                msg=f"ev-{i}",
                args=(),
                exc_info=None,
            )
        )
    assert [q.get_nowait().getMessage(), q.get_nowait().getMessage()] == [
        "ev-2",
        "ev-3",
    ]
