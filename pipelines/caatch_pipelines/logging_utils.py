"""Non-blocking structured ECS JSON logging & per-run correlation for `caatch_pipelines`.

Every log record emitted during a batch pipeline run flows through a bounded non-blocking
`QueueHandler` drained by a background `QueueListener` thread so stdout I/O never stalls
async database/network work. Active `pipeline.name`, `pipeline.run_id`, and `pipeline.stage`
are propagated via `ContextVar` so every sub-step log is directly filterable in Kibana.
"""

from __future__ import annotations

import atexit
import json
import logging
import logging.handlers
import os
import queue
import sys
from collections.abc import Iterator
from contextlib import contextmanager, suppress
from contextvars import ContextVar
from datetime import UTC, datetime
from typing import Any

_pipeline_ctx: ContextVar[dict[str, str] | None] = ContextVar(
    "caatch_pipeline_ctx", default=None
)

_STANDARD_LOG_ATTRS: frozenset[str] = frozenset(
    {
        "args",
        "asctime",
        "created",
        "exc_info",
        "exc_text",
        "filename",
        "funcName",
        "levelname",
        "levelno",
        "lineno",
        "module",
        "msecs",
        "message",
        "msg",
        "name",
        "pathname",
        "process",
        "processName",
        "relativeCreated",
        "stack_info",
        "thread",
        "threadName",
        "taskName",
    }
)


class PipelineECSJsonFormatter(logging.Formatter):
    """Formats every pipeline log record as single-line ECS JSON with run/stage context."""

    def __init__(self, service_name: str = "pipelines") -> None:
        super().__init__()
        self._service_name = service_name
        self._environment = os.getenv("ENVIRONMENT", "dev")
        self._build_tag = os.getenv("IMAGE_TAG", "local-dev")

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "@timestamp": datetime.fromtimestamp(record.created, tz=UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
            "service": {
                "name": self._service_name,
                "version": self._build_tag,
                "environment": self._environment,
            },
            "environment": self._environment,
        }

        ctx = _pipeline_ctx.get()
        if ctx:
            payload["pipeline"] = {k: v for k, v in ctx.items() if v}
            payload.setdefault(
                "event",
                {"kind": "pipeline_log", "category": "pipeline", "outcome": "unknown"},
            )

        for key, value in record.__dict__.items():
            if key in _STANDARD_LOG_ATTRS or key.startswith("_"):
                continue
            if (
                key == "pipeline"
                and isinstance(value, dict)
                and isinstance(payload.get("pipeline"), dict)
            ):
                payload["pipeline"] = {**payload["pipeline"], **value}
            else:
                payload[key] = value

        if record.exc_info:
            exc_type = record.exc_info[0].__name__ if record.exc_info[0] else "Error"
            payload["error"] = {
                "type": exc_type,
                "message": str(record.exc_info[1]) if record.exc_info[1] else "",
                "stack_trace": self.formatException(record.exc_info),
            }

        return json.dumps(payload, default=str, ensure_ascii=False)


class _NonBlockingQueueHandler(logging.handlers.QueueHandler):
    """Non-blocking QueueHandler that drops the oldest record if the queue fills."""

    def __init__(self, log_queue: queue.Queue[logging.LogRecord]) -> None:
        super().__init__(log_queue)
        self._bounded_queue = log_queue

    def prepare(self, record: logging.LogRecord) -> logging.LogRecord:
        # Capture ContextVar on the CALLER thread before handing off to QueueListener thread!
        ctx = _pipeline_ctx.get()
        if ctx:
            clean_ctx = {k: v for k, v in ctx.items() if v}
            existing = getattr(record, "pipeline", None)
            if isinstance(existing, dict):
                record.pipeline = {**clean_ctx, **existing}
            else:
                record.pipeline = clean_ctx
            if getattr(record, "event", None) is None:
                record.event = {
                    "kind": "pipeline_log",
                    "category": "pipeline",
                    "outcome": "unknown",
                }
        prepared: logging.LogRecord = super().prepare(record)
        return prepared

    def enqueue(self, record: logging.LogRecord) -> None:
        try:
            self._bounded_queue.put_nowait(record)
        except queue.Full:
            with suppress(queue.Empty):
                self._bounded_queue.get_nowait()
            with suppress(queue.Full):
                self._bounded_queue.put_nowait(record)


class _PipelineLoggingRuntime:
    """Manages the QueueListener lifecycle cleanly without Python `global`."""

    def __init__(self) -> None:
        self.listener: logging.handlers.QueueListener | None = None
        self.queue: queue.Queue[logging.LogRecord] | None = None

    def stop(self) -> None:
        if self.listener is not None:
            with suppress(Exception):
                self.listener.stop()
            self.listener = None


_runtime = _PipelineLoggingRuntime()
atexit.register(_runtime.stop)


def configure_pipeline_logging(service_name: str = "pipelines") -> logging.Logger:
    """Configure non-blocking ECS JSON logging for all `caatch_pipelines.*` loggers."""
    level_name = os.getenv("LOG_LEVEL", "INFO").upper()
    log_format = os.getenv("LOG_FORMAT", "json").lower()
    level = getattr(logging, level_name, logging.INFO)

    logger = logging.getLogger("caatch_pipelines")
    logger.setLevel(level)
    logger.propagate = False

    if not logger.handlers:
        stream_handler = logging.StreamHandler(sys.stdout)
        stream_handler.setLevel(level)
        if log_format == "json":
            stream_handler.setFormatter(
                PipelineECSJsonFormatter(service_name=service_name)
            )
        else:
            stream_handler.setFormatter(
                logging.Formatter("%(asctime)s %(levelname)s %(name)s %(message)s")
            )

        if "pytest" in sys.modules:
            logger.addHandler(stream_handler)
        else:
            log_queue: queue.Queue[logging.LogRecord] = queue.Queue(maxsize=10000)
            q_handler = _NonBlockingQueueHandler(log_queue)
            q_handler.setLevel(level)
            listener = logging.handlers.QueueListener(
                log_queue, stream_handler, respect_handler_level=True
            )
            listener.start()
            _runtime.queue = log_queue
            _runtime.listener = listener
            logger.addHandler(q_handler)

    return logger


def shutdown_pipeline_logging() -> None:
    """Flush and stop the background QueueListener before CronJob process exit."""
    _runtime.stop()


pipeline_logger = configure_pipeline_logging("pipelines")


@contextmanager
def pipeline_log_context(
    pipeline_name: str,
    *,
    run_id: str | None = None,
    stage: str | None = None,
) -> Iterator[None]:
    """Attach `pipeline.name`, `pipeline.run_id`, and `pipeline.stage` to all logs in scope."""
    prev = _pipeline_ctx.get() or {}
    merged = dict(prev)
    if pipeline_name:
        merged["name"] = pipeline_name
    if run_id is not None:
        merged["run_id"] = run_id
    if stage is not None:
        merged["stage"] = stage
    token = _pipeline_ctx.set(merged)
    try:
        yield
    finally:
        _pipeline_ctx.reset(token)


def emit_pipeline_run_log(
    pipeline_name: str,
    *,
    run_id: str | None = None,
    stage: str | None = None,
    stats: dict[str, Any] | None = None,
    status: str = "succeeded",
    error_type: str | None = None,
    error_message: str | None = None,
    error_traceback: str | None = None,
) -> None:
    """Emit a non-blocking structured ECS `pipeline_run` event for Kibana dashboards."""
    duration_ms = float((stats or {}).get("duration_ms") or 0.0)
    norm_status = status.lower()
    is_error = norm_status in {"failed", "failure", "error"}
    outcome = (
        "failure"
        if is_error
        else ("unknown" if norm_status == "running" else "success")
    )
    ctx = _pipeline_ctx.get() or {}
    pipeline_fields: dict[str, Any] = {
        "name": pipeline_name,
        "status": "failed" if is_error else norm_status,
        "duration_ms": duration_ms,
        "stats": stats or {},
    }
    eff_run_id = run_id or ctx.get("run_id")
    eff_stage = stage or ctx.get("stage")
    if eff_run_id:
        pipeline_fields["run_id"] = eff_run_id
    if eff_stage:
        pipeline_fields["stage"] = eff_stage

    extra: dict[str, Any] = {
        "event": {"kind": "pipeline_run", "category": "pipeline", "outcome": outcome},
        "pipeline": pipeline_fields,
        "latency_ms": duration_ms,
    }
    if is_error or error_type or error_message or error_traceback:
        extra["error"] = {
            "type": error_type or "PipelineError",
            "message": error_message or "",
            "stack_trace": error_traceback or "",
        }

    msg = (
        f"pipeline.{pipeline_name} FAILED in {duration_ms:.1f}ms: {error_message or 'unknown error'}"
        if is_error
        else f"pipeline.{pipeline_name} {norm_status} in {duration_ms:.1f}ms"
    )
    if is_error:
        pipeline_logger.error(msg, extra=extra)
    else:
        pipeline_logger.info(msg, extra=extra)


def emit_pipeline_stage_log(
    pipeline_name: str,
    stage: str,
    *,
    status: str = "succeeded",
    duration_ms: float = 0.0,
    stats: dict[str, Any] | None = None,
    error_type: str | None = None,
    error_message: str | None = None,
    error_traceback: str | None = None,
) -> None:
    """Emit a non-blocking per-stage structured log correlated with the active `pipeline.run_id`."""
    is_error = status.lower() in {"failed", "failure", "error"}
    outcome = (
        "failure" if is_error else ("unknown" if status == "running" else "success")
    )
    ctx = _pipeline_ctx.get() or {}
    stage_pipeline: dict[str, Any] = {
        "name": pipeline_name,
        "stage": stage,
        "status": status,
        "duration_ms": round(duration_ms, 2),
        "stats": stats or {},
    }
    if ctx.get("run_id"):
        stage_pipeline["run_id"] = ctx["run_id"]
    extra: dict[str, Any] = {
        "event": {"kind": "pipeline_stage", "category": "pipeline", "outcome": outcome},
        "pipeline": stage_pipeline,
        "latency_ms": round(duration_ms, 2),
    }
    if is_error or error_type or error_message or error_traceback:
        extra["error"] = {
            "type": error_type or "StageError",
            "message": error_message or "",
            **({"stack_trace": error_traceback[-8000:]} if error_traceback else {}),
        }
    msg = (
        f"pipeline.{pipeline_name}.{stage} FAILED ({duration_ms:.1f}ms): {error_message or ''}"
        if is_error
        else f"pipeline.{pipeline_name}.{stage} {status} ({duration_ms:.1f}ms)"
    )
    if is_error:
        pipeline_logger.error(msg, extra=extra)
    else:
        pipeline_logger.info(msg, extra=extra)


def emit_quality_report_log(report: dict[str, Any]) -> None:
    """Emit structured `quality_report` metrics so Kibana Quality & Graph panels stay populated."""
    score = float(report.get("overall_score") or 0.0)
    status = str(report.get("overall_status") or "unknown")
    snapshot = report.get("graph_snapshot") or {}
    checks_summary = {
        str(c.get("name")): float(c.get("score") or 0.0)
        for c in (report.get("checks") or [])
        if isinstance(c, dict) and c.get("name")
    }
    extra: dict[str, Any] = {
        "event": {
            "kind": "quality_report",
            "category": "data_quality",
            "outcome": "success" if status == "pass" else status,
        },
        "quality": {
            "overall_score": score,
            "overall_status": status,
            "passed_checks": int(report.get("passed_checks") or 0),
            "warned_checks": int(report.get("warned_checks") or 0),
            "failed_checks": int(report.get("failed_checks") or 0),
            "check_scores": checks_summary,
        },
        "graph": snapshot,
    }
    msg = f"data_quality score={score:.2f} status={status}"
    if status == "fail":
        pipeline_logger.error(msg, extra=extra)
    elif status == "warn":
        pipeline_logger.warning(msg, extra=extra)
    else:
        pipeline_logger.info(msg, extra=extra)
