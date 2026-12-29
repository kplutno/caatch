"""Structured JSON observability, request tracing middleware, and pipeline telemetry.

Produces Elastic Common Schema (ECS)-compatible JSON logs on stdout (collected by
Filebeat in dev or cloud log agents in staging/prod) and optionally ships structured
events directly to Logstash HTTP input in dev when `LOGSTASH_HTTP_URL` is set.
"""

import asyncio
import json
import logging
import os
import re
import sys
import time
import uuid
from contextvars import ContextVar
from datetime import UTC, datetime
from typing import Any

import httpx
from starlette.middleware.base import BaseHTTPMiddleware, RequestResponseEndpoint
from starlette.requests import Request
from starlette.responses import Response

request_id_ctx: ContextVar[str | None] = ContextVar("request_id", default=None)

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


class ECSJsonFormatter(logging.Formatter):
    """Formats Python log records as single-line ECS-compatible JSON."""

    def __init__(self, service_name: str = "backend") -> None:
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
        req_id = request_id_ctx.get()
        if req_id:
            payload["request_id"] = req_id

        for key, value in record.__dict__.items():
            if key not in _STANDARD_LOG_ATTRS and not key.startswith("_"):
                payload[key] = value

        if record.exc_info:
            exc_type = record.exc_info[0].__name__ if record.exc_info[0] else "Error"
            payload["error"] = {
                "type": exc_type,
                "message": str(record.exc_info[1]) if record.exc_info[1] else "",
                "stack_trace": self.formatException(record.exc_info),
            }

        return json.dumps(payload, default=str, ensure_ascii=False)


class _AsyncLogstashShipper:
    """Best-effort non-blocking HTTP shipper to Logstash (used in dev when enabled)."""

    def __init__(self, url: str) -> None:
        self._url = url
        self._client = httpx.AsyncClient(timeout=2.0)

    async def send(self, event: dict[str, Any]) -> None:
        try:
            await self._client.post(self._url, json=event)
        except (httpx.HTTPError, OSError, RuntimeError):
            # Observability shipping must never break API requests
            return

    async def aclose(self) -> None:
        await self._client.aclose()


class _ShipperRegistry:
    """Lazily manages a single HTTP Logstash shipper keyed by URL without globals."""

    def __init__(self) -> None:
        self._url: str = ""
        self._shipper: _AsyncLogstashShipper | None = None

    def get(self) -> _AsyncLogstashShipper | None:
        url = os.getenv("LOGSTASH_HTTP_URL", "").strip()
        if not url:
            return None
        if self._shipper is None or self._url != url:
            self._url = url
            self._shipper = _AsyncLogstashShipper(url)
        return self._shipper


_shipper_registry = _ShipperRegistry()


def _get_shipper() -> _AsyncLogstashShipper | None:
    return _shipper_registry.get()


def _schedule_ship(event: dict[str, Any]) -> None:
    shipper = _get_shipper()
    if shipper is None:
        return
    try:
        loop = asyncio.get_running_loop()
        loop.create_task(shipper.send(event))
    except RuntimeError:
        return


def configure_logging(service_name: str = "backend") -> logging.Logger:
    """Configure root + app loggers with structured ECS JSON formatting."""
    level_name = os.getenv("LOG_LEVEL", "INFO").upper()
    log_format = os.getenv("LOG_FORMAT", "json").lower()
    level = getattr(logging, level_name, logging.INFO)

    logger = logging.getLogger("caatch")
    logger.setLevel(level)
    logger.propagate = False

    if not logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        handler.setLevel(level)
        if log_format == "json":
            handler.setFormatter(ECSJsonFormatter(service_name=service_name))
        else:
            handler.setFormatter(
                logging.Formatter("%(asctime)s %(levelname)s %(name)s %(message)s")
            )
        logger.addHandler(handler)

    return logger


obs_logger = configure_logging("backend")


def _status_class(status_code: int) -> str:
    if 200 <= status_code < 300:
        return "2xx"
    if 300 <= status_code < 400:
        return "3xx"
    if 400 <= status_code < 500:
        return "4xx"
    return "5xx"


def log_pipeline_event(
    pipeline_name: str,
    *,
    stats: dict[str, Any],
    status: str = "success",
) -> None:
    """Emit a structured telemetry event for a completed backend pipeline run."""
    duration_ms = float(stats.get("duration_ms") or 0.0)
    event_fields: dict[str, Any] = {
        "event": {"kind": "pipeline_run", "category": "pipeline", "outcome": status},
        "pipeline": {
            "name": pipeline_name,
            "duration_ms": duration_ms,
            "stats": stats,
        },
        "latency_ms": duration_ms,
    }
    obs_logger.info(
        f"pipeline.{pipeline_name} completed in {duration_ms:.1f}ms",
        extra=event_fields,
    )
    _schedule_ship(
        {
            "@timestamp": datetime.now(UTC).isoformat(),
            "level": "INFO" if status == "success" else "ERROR",
            "logger": "caatch.pipeline",
            "message": f"pipeline.{pipeline_name} completed in {duration_ms:.1f}ms",
            "service": {
                "name": "backend",
                "version": os.getenv("IMAGE_TAG", "local-dev"),
                "environment": os.getenv("ENVIRONMENT", "dev"),
            },
            "environment": os.getenv("ENVIRONMENT", "dev"),
            "request_id": request_id_ctx.get(),
            **event_fields,
        }
    )


def log_security_event(
    action: str,
    *,
    outcome: str = "success",
    user_email: str | None = None,
    user_role: str | None = None,
    client_ip: str | None = None,
    details: dict[str, Any] | None = None,
) -> None:
    """Emit a structured ECS authentication/RBAC security audit event into ELK."""
    fields: dict[str, Any] = {
        "event": {
            "kind": "security_audit",
            "category": "authentication",
            "action": action,
            "outcome": outcome,
        },
        "user": {"email": user_email, "role": user_role},
        "client_ip": client_ip,
        "security": details or {},
    }
    msg = f"security.{action} ({outcome}) user={user_email or 'anonymous'}"
    if outcome == "failure":
        obs_logger.warning(msg, extra=fields)
    else:
        obs_logger.info(msg, extra=fields)
    _schedule_ship(
        {
            "@timestamp": datetime.now(UTC).isoformat(),
            "level": "WARNING" if outcome == "failure" else "INFO",
            "logger": "caatch.security",
            "message": msg,
            "service": {
                "name": "backend",
                "version": os.getenv("IMAGE_TAG", "local-dev"),
                "environment": os.getenv("ENVIRONMENT", "dev"),
            },
            "environment": os.getenv("ENVIRONMENT", "dev"),
            "request_id": request_id_ctx.get(),
            **fields,
        }
    )


def log_quality_metrics(report: dict[str, Any]) -> None:
    """Emit structured data-quality & graph-inventory metrics for Kibana dashboards."""
    score = float(report.get("overall_score") or 0.0)
    status = str(report.get("overall_status") or "unknown")
    snapshot = report.get("graph_snapshot") or {}
    checks_summary = {
        str(c.get("name")): float(c.get("score") or 0.0)
        for c in (report.get("checks") or [])
        if isinstance(c, dict) and c.get("name")
    }
    fields: dict[str, Any] = {
        "event": {
            "kind": "quality_report",
            "category": "data_quality",
            "outcome": status,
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
    obs_logger.info(msg, extra=fields)
    _schedule_ship(
        {
            "@timestamp": datetime.now(UTC).isoformat(),
            "level": "INFO" if status == "pass" else "WARNING",
            "logger": "caatch.quality",
            "message": msg,
            "service": {
                "name": "backend",
                "version": os.getenv("IMAGE_TAG", "local-dev"),
                "environment": os.getenv("ENVIRONMENT", "dev"),
            },
            "environment": os.getenv("ENVIRONMENT", "dev"),
            "request_id": request_id_ctx.get(),
            **fields,
        }
    )


_SAFE_REQUEST_ID_RE = re.compile(r"^[A-Za-z0-9._-]{1,64}$")


class ObservabilityMiddleware(BaseHTTPMiddleware):
    """Attaches X-Request-ID and emits structured HTTP request telemetry logs."""

    async def dispatch(
        self, request: Request, call_next: RequestResponseEndpoint
    ) -> Response:
        raw_req_id = (request.headers.get("x-request-id") or "").strip()
        req_id = (
            raw_req_id
            if raw_req_id and _SAFE_REQUEST_ID_RE.match(raw_req_id)
            else uuid.uuid4().hex
        )
        token = request_id_ctx.set(req_id)
        t0 = time.perf_counter()
        status_code = 500
        error_info: dict[str, str] | None = None
        try:
            response = await call_next(request)
            status_code = response.status_code
            response.headers["X-Request-ID"] = req_id
            return response
        except Exception as exc:
            error_info = {"type": type(exc).__name__, "message": str(exc)}
            raise
        finally:
            latency_ms = round((time.perf_counter() - t0) * 1000.0, 2)
            route_obj = request.scope.get("route")
            route_path = getattr(route_obj, "path", None) or request.url.path
            status_cls = _status_class(status_code)
            level = (
                "ERROR"
                if status_code >= 500
                else ("WARNING" if status_code >= 400 else "INFO")
            )
            fields: dict[str, Any] = {
                "event": {"kind": "http_request", "category": "web"},
                "http": {
                    "method": request.method,
                    "path": request.url.path,
                    "route": route_path,
                    "query": request.url.query,
                    "status_code": status_code,
                    "status_class": status_cls,
                },
                "latency_ms": latency_ms,
                "client_ip": request.client.host if request.client else None,
                "user_agent": request.headers.get("user-agent"),
            }
            if error_info:
                fields["error"] = error_info

            msg = f"{request.method} {route_path} -> {status_code} ({latency_ms}ms)"
            if level == "ERROR":
                obs_logger.error(msg, extra=fields)
            elif level == "WARNING":
                obs_logger.warning(msg, extra=fields)
            else:
                obs_logger.info(msg, extra=fields)

            # Avoid spamming Logstash with k8s health probes unless failing
            if route_path != "/api/health" or status_code >= 400:
                _schedule_ship(
                    {
                        "@timestamp": datetime.now(UTC).isoformat(),
                        "level": level,
                        "logger": "caatch.http",
                        "message": msg,
                        "service": {
                            "name": "backend",
                            "version": os.getenv("IMAGE_TAG", "local-dev"),
                            "environment": os.getenv("ENVIRONMENT", "dev"),
                        },
                        "environment": os.getenv("ENVIRONMENT", "dev"),
                        "request_id": req_id,
                        **fields,
                    }
                )
            request_id_ctx.reset(token)
