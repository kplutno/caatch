"""Unit tests for structured ECS JSON logging, request tracing, and pipeline telemetry."""

import json
import logging

import pytest
from httpx import AsyncClient

from app.observability import ECSJsonFormatter, log_pipeline_event


def test_ecs_json_formatter_outputs_structured_fields() -> None:
    formatter = ECSJsonFormatter(service_name="backend")
    record = logging.LogRecord(
        name="caatch.test",
        level=logging.INFO,
        pathname="test.py",
        lineno=10,
        msg="hello %s",
        args=("world",),
        exc_info=None,
    )
    record.latency_ms = 12.5
    formatted = formatter.format(record)
    parsed = json.loads(formatted)

    assert parsed["level"] == "INFO"
    assert parsed["message"] == "hello world"
    assert parsed["service"]["name"] == "backend"
    assert parsed["latency_ms"] == 12.5
    assert "@timestamp" in parsed


@pytest.mark.asyncio
async def test_observability_middleware_attaches_request_id_and_logs_request(
    client: AsyncClient,
    caplog: pytest.LogCaptureFixture,
) -> None:
    logger = logging.getLogger("caatch")
    prev_propagate = logger.propagate
    logger.propagate = True
    try:
        with caplog.at_level(logging.INFO, logger="caatch"):
            resp = await client.get(
                "/api/health", headers={"X-Request-ID": "trace-abc-123"}
            )
            assert resp.status_code == 200
            assert resp.headers["X-Request-ID"] == "trace-abc-123"

            resp2 = await client.get("/api/greet?name=Observability")
            assert resp2.status_code == 200
            assert len(resp2.headers["X-Request-ID"]) >= 16

        http_records = [
            getattr(r, "http", {}) for r in caplog.records if getattr(r, "http", None)
        ]
        assert any(
            h["route"] == "/api/greet" and h["status_class"] == "2xx"
            for h in http_records
        )
        assert all(
            getattr(r, "latency_ms", None) is not None
            for r in caplog.records
            if getattr(r, "http", None)
        )
    finally:
        logger.propagate = prev_propagate


def test_log_pipeline_event_emits_structured_pipeline_metrics(
    caplog: pytest.LogCaptureFixture,
) -> None:
    logger = logging.getLogger("caatch")
    prev_propagate = logger.propagate
    logger.propagate = True
    try:
        with caplog.at_level(logging.INFO, logger="caatch"):
            log_pipeline_event(
                "deduplicate",
                stats={"entities_merged": 12, "duration_ms": 48.2},
            )
        rec = caplog.records[-1]
        pipe = getattr(rec, "pipeline", {})
        assert pipe["name"] == "deduplicate"
        assert pipe["duration_ms"] == 48.2
        assert pipe["stats"]["entities_merged"] == 12
    finally:
        logger.propagate = prev_propagate
