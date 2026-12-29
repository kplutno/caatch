import logging
import os
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.middleware.cors import CORSMiddleware
from fastapi.middleware.gzip import GZipMiddleware
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException

from app.api import (
    admin,
    auth,
    connection,
    event,
    graph,
    organization,
    person,
    place,
    publication,
    source,
    system,
    user,
)
from app.database import async_session_factory
from app.observability import (
    ObservabilityMiddleware,
    configure_logging,
    log_backend_error,
    request_id_ctx,
    shutdown_logging,
)
from app.services.security import SecurityHeadersMiddleware, ensure_bootstrap_admin

configure_logging("backend")
_logger = logging.getLogger("caatch")


@asynccontextmanager
async def lifespan(_app: FastAPI) -> AsyncGenerator[None, None]:
    _logger.info(
        "Caatch API starting (env=%s, version=%s)",
        os.getenv("ENVIRONMENT", "dev"),
        os.getenv("IMAGE_TAG", "local-dev"),
    )
    try:
        async with async_session_factory() as session:
            await ensure_bootstrap_admin(session)
    except Exception as exc:  # noqa: BLE001
        _logger.warning(
            "Skipped bootstrap admin seed during startup: %s", exc, exc_info=True
        )
    yield
    _logger.info("Caatch API shutting down — flushing non-blocking log queues")
    await shutdown_logging()


_is_production = os.getenv("ENVIRONMENT", "dev").lower() in {"prod", "production"}

app = FastAPI(
    title="Caatch API",
    description="Contact and network relationship management API",
    version=os.getenv("IMAGE_TAG", "local-dev"),
    docs_url=None if _is_production else "/docs",
    redoc_url=None if _is_production else "/redoc",
    openapi_url=None if _is_production else "/openapi.json",
    lifespan=lifespan,
)


@app.exception_handler(StarletteHTTPException)
async def _http_exception_handler(
    request: Request, exc: StarletteHTTPException
) -> JSONResponse:
    # Log every 5xx error and non-routine 4xx errors cleanly into ELK
    if exc.status_code >= 500 or (
        exc.status_code >= 400 and request.url.path != "/api/auth/me"
    ):
        log_backend_error(
            method=request.method,
            path=request.url.path,
            status_code=exc.status_code,
            exc=exc,
            detail=str(exc.detail),
        )
    return JSONResponse(
        status_code=exc.status_code,
        content={"detail": exc.detail},
        headers=getattr(exc, "headers", None),
    )


@app.exception_handler(RequestValidationError)
async def _validation_exception_handler(
    request: Request, exc: RequestValidationError
) -> JSONResponse:
    # Strip raw `input` payloads so passwords or sensitive form fields are never echoed or logged
    sanitized_errors = [
        {k: v for k, v in err.items() if k != "input"} for err in exc.errors()
    ]
    log_backend_error(
        method=request.method,
        path=request.url.path,
        status_code=422,
        exc=exc,
        detail=str(sanitized_errors)[:600],
    )
    return JSONResponse(status_code=422, content={"detail": sanitized_errors})


@app.exception_handler(Exception)
async def _unhandled_exception_handler(
    request: Request, exc: Exception
) -> JSONResponse:
    log_backend_error(
        method=request.method,
        path=request.url.path,
        status_code=500,
        exc=exc,
    )
    return JSONResponse(
        status_code=500,
        content={
            "detail": "Internal server error",
            "request_id": request_id_ctx.get(),
        },
    )


# --- Security Headers, Observability & HTTP GZip Compression ---
app.add_middleware(SecurityHeadersMiddleware)
app.add_middleware(ObservabilityMiddleware)
app.add_middleware(GZipMiddleware, minimum_size=1024)

# --- Strict CORS (explicit origins when credentials/cookies are enabled) ---
raw_origins = os.getenv(
    "ALLOWED_ORIGINS",
    "http://localhost:3000,http://127.0.0.1:3000",
)
origins = [o.strip() for o in raw_origins.split(",") if o.strip()]

app.add_middleware(
    CORSMiddleware,
    allow_origins=origins,
    allow_credentials="*" not in origins,
    allow_methods=["GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS"],
    allow_headers=["Authorization", "Content-Type", "X-CSRF-Token", "X-Request-ID"],
)

# --- Routers ---
app.include_router(auth.router)
app.include_router(admin.router)
app.include_router(system.router)
app.include_router(user.router)
app.include_router(connection.router)
app.include_router(graph.router)
app.include_router(person.router)
app.include_router(event.router)
app.include_router(place.router)
app.include_router(organization.router)
app.include_router(publication.router)
app.include_router(source.router)
