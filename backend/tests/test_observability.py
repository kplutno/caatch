"""Unit tests for non-blocking structured ECS JSON logging, request tracing, and audit telemetry."""

import json
import logging
import queue
from datetime import UTC, datetime

import pytest
from httpx import AsyncClient

from app.observability import (
    ECSJsonFormatter,
    _NonBlockingQueueHandler,
    build_kibana_pipeline_logs_url,
    log_admin_event,
    log_backend_error,
    log_db_retry,
    request_id_ctx,
)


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


def test_non_blocking_queue_handler_never_blocks_on_overflow() -> None:
    q: queue.Queue[logging.LogRecord] = queue.Queue(maxsize=2)
    handler = _NonBlockingQueueHandler(q)
    for idx in range(5):
        handler.emit(
            logging.LogRecord(
                name="caatch.test",
                level=logging.INFO,
                pathname="test.py",
                lineno=1,
                msg=f"msg-{idx}",
                args=(),
                exc_info=None,
            )
        )
    # Bounded at maxsize=2, drops oldest records instead of blocking
    drained = [q.get_nowait().getMessage(), q.get_nowait().getMessage()]
    assert drained == ["msg-3", "msg-4"]
    assert q.empty()


def test_non_blocking_queue_handler_captures_request_id_on_caller_thread() -> None:
    q: queue.Queue[logging.LogRecord] = queue.Queue(maxsize=4)
    handler = _NonBlockingQueueHandler(q)
    formatter = ECSJsonFormatter(service_name="backend")
    token = request_id_ctx.set("req-xyz-789")
    try:
        handler.emit(
            logging.LogRecord(
                name="caatch.test",
                level=logging.INFO,
                pathname="test.py",
                lineno=1,
                msg="inside request",
                args=(),
                exc_info=None,
            )
        )
    finally:
        request_id_ctx.reset(token)

    # Format outside request_id_ctx (simulating background QueueListener thread)
    parsed = json.loads(formatter.format(q.get_nowait()))
    assert parsed["request_id"] == "req-xyz-789"


def test_kibana_discover_url_uses_index_data_view_and_normalizes_pipeline_name(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("KIBANA_PUBLIC_URL", "http://localhost:5601")
    monkeypatch.setenv("KIBANA_DATA_VIEW_ID", "caatch-logs-dev")
    started = datetime(2026, 12, 29, 15, 0, 0, tzinfo=UTC)
    url = build_kibana_pipeline_logs_url(
        run_id="run-1234",
        pipeline_name="live_sync",
        started_at=started,
        finished_at=started,
    )
    assert url is not None
    assert "dataSource:(dataViewId:'caatch-logs-dev',type:dataView)" in url
    assert "pipeline.run_id" in url
    assert "live_sync" in url
    assert "live-sync" in url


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


def test_admin_and_db_retry_structured_audit_logs(
    caplog: pytest.LogCaptureFixture,
) -> None:
    logger = logging.getLogger("caatch")
    prev_propagate = logger.propagate
    logger.propagate = True
    try:
        with caplog.at_level(logging.INFO, logger="caatch"):
            log_admin_event(
                "geo_scope_updated",
                actor_email="admin@caatch.app",
                actor_role="admin",
                target="EU",
                details={"country_count": 27},
            )
            log_db_retry(
                attempt=1,
                max_attempts=3,
                delay_seconds=0.12,
                error="40001 restart transaction",
            )
        admin_rec = next(
            r
            for r in caplog.records
            if getattr(r, "event", {}).get("kind") == "admin_audit"
        )
        assert getattr(admin_rec, "admin", {})["target"] == "EU"
        retry_rec = next(
            r
            for r in caplog.records
            if getattr(r, "event", {}).get("kind") == "db_retry"
        )
        assert getattr(retry_rec, "db", {})["attempt"] == 1

        try:
            raise RuntimeError("simulated backend boom")
        except RuntimeError as boom:
            log_backend_error(
                method="GET",
                path="/api/boom",
                status_code=500,
                exc=boom,
            )
        err_rec = next(
            r
            for r in caplog.records
            if getattr(r, "event", {}).get("kind") == "api_error"
        )
        assert getattr(err_rec, "error", {})["type"] == "RuntimeError"
        assert "simulated backend boom" in getattr(err_rec, "error", {})["stack_trace"]
    finally:
        logger.propagate = prev_propagate
