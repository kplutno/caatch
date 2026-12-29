"""Non-blocking structured ECS JSON observability, request tracing, and Kibana deep links.

All log records are emitted through a bounded non-blocking `QueueHandler` drained by a
background `QueueListener` thread so stdout/stderr I/O NEVER blocks the asyncio event loop.
In dev ELK, optional Logstash HTTP shipping also flows through a bounded `asyncio.Queue`
drained by a single background task (zero per-request task spawning).
"""

import asyncio
import atexit
import json
import logging
import logging.handlers
import os
import queue
import re
import sys
import time
import traceback
import uuid
from contextlib import suppress
from contextvars import ContextVar
from datetime import UTC, datetime, timedelta
from typing import Any
from urllib.parse import quote

import httpx
from starlette.datastructures import Headers, MutableHeaders
from starlette.types import ASGIApp, Message, Receive, Scope, Send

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

_SAFE_REQUEST_ID_RE = re.compile(r"^[A-Za-z0-9._-]{1,64}$")
_SLOW_REQUEST_WARN_MS = float(os.getenv("SLOW_REQUEST_WARN_MS", "1000.0"))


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

        payload.update(
            {
                key: value
                for key, value in record.__dict__.items()
                if key not in _STANDARD_LOG_ATTRS and not key.startswith("_")
            }
        )

        if record.exc_info:
            exc_type = record.exc_info[0].__name__ if record.exc_info[0] else "Error"
            payload["error"] = {
                "type": exc_type,
                "message": str(record.exc_info[1]) if record.exc_info[1] else "",
                "stack_trace": self.formatException(record.exc_info),
            }

        return json.dumps(payload, default=str, ensure_ascii=False)


class _NonBlockingQueueHandler(logging.handlers.QueueHandler):
    """QueueHandler that never blocks the caller thread (drops oldest record on overflow)."""

    def __init__(self, log_queue: queue.Queue[logging.LogRecord]) -> None:
        super().__init__(log_queue)
        self._bounded_queue = log_queue

    def prepare(self, record: logging.LogRecord) -> logging.LogRecord:
        # Capture request_id ContextVar on the caller thread before handing off to QueueListener!
        req_id = request_id_ctx.get()
        if req_id and not getattr(record, "request_id", None):
            record.request_id = req_id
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


class _LoggingRuntime:
    """Owns the background QueueListener without Python `global` statements."""

    def __init__(self) -> None:
        self.listener: logging.handlers.QueueListener | None = None
        self.queue: queue.Queue[logging.LogRecord] | None = None

    def stop(self) -> None:
        if self.listener is not None:
            with suppress(Exception):
                self.listener.stop()
            self.listener = None


_logging_runtime = _LoggingRuntime()
atexit.register(_logging_runtime.stop)


class _AsyncLogstashShipper:
    """Bounded, non-blocking background HTTP shipper to Logstash (used in dev ELK)."""

    def __init__(self, url: str, max_queue_size: int = 2048) -> None:
        self._url = url
        self._client = httpx.AsyncClient(timeout=2.0)
        self._queue: asyncio.Queue[dict[str, Any]] = asyncio.Queue(
            maxsize=max_queue_size
        )
        self._worker_task: asyncio.Task[None] | None = None

    def enqueue_nowait(self, event: dict[str, Any]) -> None:
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            return
        if self._worker_task is None or self._worker_task.done():
            self._worker_task = loop.create_task(self._drain_loop())
        try:
            self._queue.put_nowait(event)
        except asyncio.QueueFull:
            with suppress(asyncio.QueueEmpty):
                self._queue.get_nowait()
            with suppress(asyncio.QueueFull):
                self._queue.put_nowait(event)

    async def _drain_loop(self) -> None:
        try:
            while True:
                event = await self._queue.get()
                try:
                    await self._client.post(self._url, json=event)
                except (httpx.HTTPError, OSError, RuntimeError):
                    pass
                finally:
                    self._queue.task_done()
        except asyncio.CancelledError:
            return

    async def aclose(self) -> None:
        if self._worker_task is not None and not self._worker_task.done():
            self._worker_task.cancel()
            with suppress(asyncio.CancelledError):
                await self._worker_task
        await self._client.aclose()


class _ShipperRegistry:
    """Lazily manages a single bounded Logstash shipper keyed by URL without globals."""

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

    async def aclose(self) -> None:
        if self._shipper is not None:
            await self._shipper.aclose()
            self._shipper = None
            self._url = ""


_shipper_registry = _ShipperRegistry()


def _schedule_ship(event: dict[str, Any]) -> None:
    shipper = _shipper_registry.get()
    if shipper is not None:
        shipper.enqueue_nowait(event)


def configure_logging(service_name: str = "backend") -> logging.Logger:
    """Configure non-blocking structured ECS JSON logging backed by a QueueListener."""
    level_name = os.getenv("LOG_LEVEL", "INFO").upper()
    log_format = os.getenv("LOG_FORMAT", "json").lower()
    level = getattr(logging, level_name, logging.INFO)

    logger = logging.getLogger("caatch")
    logger.setLevel(level)
    logger.propagate = False

    if not logger.handlers:
        stream_handler = logging.StreamHandler(sys.stdout)
        stream_handler.setLevel(level)
        if log_format == "json":
            stream_handler.setFormatter(ECSJsonFormatter(service_name=service_name))
        else:
            stream_handler.setFormatter(
                logging.Formatter("%(asctime)s %(levelname)s %(name)s %(message)s")
            )

        # In pytest (where caplog/stdout capture is active), keep synchronous handler so
        # capsys/caplog observe records deterministically; in production/runtime use
        # non-blocking QueueHandler + background QueueListener thread!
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
            _logging_runtime.queue = log_queue
            _logging_runtime.listener = listener
            logger.addHandler(q_handler)

    return logger


async def shutdown_logging() -> None:
    """Flush non-blocking log queues and close the Logstash shipper on app shutdown."""
    await _shipper_registry.aclose()
    _logging_runtime.stop()


obs_logger = configure_logging("backend")


def _status_class(status_code: int) -> str:
    if 200 <= status_code < 300:
        return "2xx"
    if 300 <= status_code < 400:
        return "3xx"
    if 400 <= status_code < 500:
        return "4xx"
    return "5xx"


def _resolve_kibana_public_url() -> str | None:
    public_url = os.getenv("KIBANA_PUBLIC_URL", "").strip().rstrip("/")
    if public_url:
        return public_url
    if (
        os.getenv("ENVIRONMENT", "dev").lower() == "dev"
        and os.getenv("LOGSTASH_HTTP_URL", "").strip()
    ):
        return "http://localhost:5601"
    return None


def _pipeline_time_window(
    started_at: datetime, finished_at: datetime | None
) -> tuple[str, str]:
    start_utc = (
        started_at.replace(tzinfo=UTC)
        if started_at.tzinfo is None
        else started_at.astimezone(UTC)
    )
    from_str = (start_utc - timedelta(minutes=5)).strftime("%Y-%m-%dT%H:%M:%S.000Z")
    if finished_at is None:
        return from_str, "now"
    end_utc = (
        finished_at.replace(tzinfo=UTC)
        if finished_at.tzinfo is None
        else finished_at.astimezone(UTC)
    )
    return (
        from_str,
        (end_utc + timedelta(minutes=10)).strftime("%Y-%m-%dT%H:%M:%S.000Z"),
    )


def build_kibana_pipeline_logs_url(
    *,
    run_id: str,
    pipeline_name: str,
    started_at: datetime,
    finished_at: datetime | None = None,
    status: str = "failed",
) -> str | None:
    """Build a direct Kibana 8.17 Discover URL scoped to a pipeline run's exact ID, name, and time window."""
    _ = status
    public_url = _resolve_kibana_public_url()
    if not public_url:
        return None

    env = os.getenv("ENVIRONMENT", "dev").strip() or "dev"
    data_view_id = os.getenv("KIBANA_DATA_VIEW_ID", "").strip() or f"caatch-logs-{env}"
    win_from, win_to = _pipeline_time_window(started_at, finished_at)

    safe_run_id = re.sub(r"[^A-Za-z0-9._-]", "", run_id)
    safe_pipe = re.sub(r"[^A-Za-z0-9._-]", "", pipeline_name)
    alt_pipe = safe_pipe.replace("_", "-")
    if alt_pipe != safe_pipe:
        kql = (
            f'pipeline.run_id:"{safe_run_id}" or '
            f'pipeline.name:"{safe_pipe}" or pipeline.name:"{alt_pipe}"'
        )
    else:
        kql = f'pipeline.run_id:"{safe_run_id}" or pipeline.name:"{safe_pipe}"'

    kql_rison = kql.replace("'", "!'")
    to_rison = "now" if win_to == "now" else f"'{win_to}'"
    g_state = (
        f"(filters:!(),refreshInterval:(pause:!t,value:0),"
        f"time:(from:'{win_from}',to:{to_rison}))"
    )
    a_state = (
        f"(columns:!(level,service.name,pipeline.name,pipeline.stage,pipeline.run_id,"
        f"pipeline.status,error.type,error.message,message),"
        f"dataSource:(dataViewId:'{data_view_id}',type:dataView),"
        f"filters:!(),"
        f"interval:auto,"
        f"query:(language:kuery,query:'{kql_rison}'),"
        f"sort:!(!('@timestamp',desc)))"
    )
    return (
        f"{public_url}/app/discover#/"
        f"?_g={quote(g_state, safe="():,!-*'")}"
        f"&_a={quote(a_state, safe="():,!-*'")}"
    )


def build_kibana_pipeline_dashboard_url(
    *,
    run_id: str,
    pipeline_name: str,
    started_at: datetime,
    finished_at: datetime | None = None,
) -> str | None:
    """Build a direct Kibana Dashboard URL into `Caatch Pipeline Run Logs` filtered to `run_id`."""
    public_url = _resolve_kibana_public_url()
    if not public_url:
        return None
    env = os.getenv("ENVIRONMENT", "dev").strip() or "dev"
    win_from, win_to = _pipeline_time_window(started_at, finished_at)
    safe_run_id = re.sub(r"[^A-Za-z0-9._-]", "", run_id)
    safe_pipe = re.sub(r"[^A-Za-z0-9._-]", "", pipeline_name)
    alt_pipe = safe_pipe.replace("_", "-")
    if alt_pipe != safe_pipe:
        kql = (
            f'pipeline.run_id:"{safe_run_id}" or '
            f'pipeline.name:"{safe_pipe}" or pipeline.name:"{alt_pipe}"'
        )
    else:
        kql = f'pipeline.run_id:"{safe_run_id}" or pipeline.name:"{safe_pipe}"'
    to_rison = "now" if win_to == "now" else f"'{win_to}'"
    g_state = (
        f"(filters:!(),refreshInterval:(pause:!t,value:0),"
        f"time:(from:'{win_from}',to:{to_rison}))"
    )
    a_state = f"(filters:!(),query:(language:kuery,query:'{kql}'))"
    return (
        f"{public_url}/app/dashboards#/view/caatch-pipeline-run-logs-{env}"
        f"?_g={quote(g_state, safe="():,!-*'")}"
        f"&_a={quote(a_state, safe="():,!-*'")}"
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
    """Emit a structured non-blocking ECS authentication/RBAC security audit event."""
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


def log_admin_event(
    action: str,
    *,
    actor_email: str,
    actor_role: str,
    target: str | None = None,
    details: dict[str, Any] | None = None,
) -> None:
    """Emit a structured non-blocking ECS audit event for admin/moderator writes."""
    fields: dict[str, Any] = {
        "event": {
            "kind": "admin_audit",
            "category": "admin",
            "action": action,
            "outcome": "success",
        },
        "user": {"email": actor_email, "role": actor_role},
        "admin": {"target": target, **(details or {})},
    }
    msg = f"admin.{action} target={target or '-'} actor={actor_email}"
    obs_logger.info(msg, extra=fields)
    _schedule_ship(
        {
            "@timestamp": datetime.now(UTC).isoformat(),
            "level": "INFO",
            "logger": "caatch.admin",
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


def log_db_retry(
    *,
    attempt: int,
    max_attempts: int,
    delay_seconds: float,
    error: str,
) -> None:
    """Emit a non-blocking structured WARNING when a CockroachDB serialization retry fires."""
    fields: dict[str, Any] = {
        "event": {
            "kind": "db_retry",
            "category": "database",
            "outcome": "retry",
        },
        "db": {
            "attempt": attempt,
            "max_attempts": max_attempts,
            "delay_s": round(delay_seconds, 3),
        },
        "error": {"type": "SerializationRetry", "message": error[:400]},
    }
    obs_logger.warning(
        "CockroachDB retry %d/%d in %.2fs: %s",
        attempt,
        max_attempts,
        delay_seconds,
        error[:200],
        extra=fields,
    )
    _schedule_ship(
        {
            "@timestamp": datetime.now(UTC).isoformat(),
            "level": "WARNING",
            "logger": "caatch.db",
            "message": f"CockroachDB retry {attempt}/{max_attempts} in {delay_seconds:.2f}s: {error[:200]}",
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


def log_backend_error(
    *,
    method: str,
    path: str,
    status_code: int,
    exc: BaseException | None = None,
    detail: str | None = None,
    stack_trace: str | None = None,
) -> None:
    """Emit a structured non-blocking ECS ERROR/WARNING record for API exceptions."""
    is_server_error = status_code >= 500
    level = "ERROR" if is_server_error else "WARNING"
    err_type = type(exc).__name__ if exc is not None else f"HTTP{status_code}"
    err_msg = (detail or (str(exc) if exc is not None else "") or err_type)[:1000]
    tb = stack_trace or (
        "".join(traceback.format_exception(type(exc), exc, exc.__traceback__))[-8000:]
        if exc is not None and is_server_error
        else ""
    )
    fields: dict[str, Any] = {
        "event": {
            "kind": "api_error",
            "category": "web",
            "outcome": "failure",
        },
        "http": {
            "method": method,
            "path": path,
            "status_code": status_code,
            "status_class": _status_class(status_code),
        },
        "error": {
            "type": err_type,
            "message": err_msg,
            **({"stack_trace": tb} if tb else {}),
        },
    }
    msg = f"{method} {path} failed ({status_code}) {err_type}: {err_msg[:240]}"
    if is_server_error:
        obs_logger.error(msg, extra=fields)
    else:
        obs_logger.warning(msg, extra=fields)
    _schedule_ship(
        {
            "@timestamp": datetime.now(UTC).isoformat(),
            "level": level,
            "logger": "caatch.error",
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


class ObservabilityMiddleware:
    """Pure ASGI middleware attaching X-Request-ID and emitting non-blocking HTTP telemetry logs."""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        req_headers = Headers(scope=scope)
        raw_req_id = (req_headers.get("x-request-id") or "").strip()
        req_id = (
            raw_req_id
            if raw_req_id and _SAFE_REQUEST_ID_RE.match(raw_req_id)
            else uuid.uuid4().hex
        )
        token = request_id_ctx.set(req_id)
        t0 = time.perf_counter()
        status_code = 500
        error_info: dict[str, str] | None = None

        async def send_with_request_id(message: Message) -> None:
            nonlocal status_code
            if message["type"] == "http.response.start":
                status_code = int(message.get("status", 200))
                headers = MutableHeaders(scope=message)
                headers["X-Request-ID"] = req_id
            await send(message)

        try:
            await self.app(scope, receive, send_with_request_id)
        except Exception as exc:
            error_info = {
                "type": type(exc).__name__,
                "message": str(exc)[:1000],
                "stack_trace": traceback.format_exc()[-8000:],
            }
            raise
        finally:
            latency_ms = round((time.perf_counter() - t0) * 1000.0, 2)
            method = str(scope.get("method", "GET"))
            path = str(scope.get("path", "/"))
            raw_qs = scope.get("query_string", b"")
            query_str = (
                raw_qs.decode("latin-1")
                if isinstance(raw_qs, (bytes, bytearray))
                else str(raw_qs or "")
            )
            route_obj = scope.get("route")
            route_path = getattr(route_obj, "path", None) or path
            status_cls = _status_class(status_code)
            is_slow = latency_ms >= _SLOW_REQUEST_WARN_MS
            level = (
                "ERROR"
                if status_code >= 500
                else ("WARNING" if (status_code >= 400 or is_slow) else "INFO")
            )
            client_tuple = scope.get("client")
            client_ip = (
                str(client_tuple[0])
                if isinstance(client_tuple, (tuple, list)) and client_tuple
                else None
            )
            fields: dict[str, Any] = {
                "event": {"kind": "http_request", "category": "web"},
                "http": {
                    "method": method,
                    "path": path,
                    "route": route_path,
                    "query": query_str,
                    "status_code": status_code,
                    "status_class": status_cls,
                },
                "latency_ms": latency_ms,
                "client_ip": client_ip,
                "user_agent": req_headers.get("user-agent"),
            }
            if error_info:
                fields["error"] = error_info

            msg = f"{method} {route_path} -> {status_code} ({latency_ms}ms)"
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
