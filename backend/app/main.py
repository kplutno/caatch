import os

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from fastapi.middleware.gzip import GZipMiddleware

from app.api import (
    admin,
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
from app.observability import ObservabilityMiddleware, configure_logging

configure_logging("backend")

app = FastAPI(
    title="Caatch API",
    description="Contact and network relationship management API",
    version=os.getenv("IMAGE_TAG", "local-dev"),
)

# --- Structured Observability & Request Tracing ---
app.add_middleware(ObservabilityMiddleware)
# --- HTTP GZip Compression for large JSON payloads (>1KB) ---
app.add_middleware(GZipMiddleware, minimum_size=1024)

# --- CORS ---
origins = os.getenv("ALLOWED_ORIGINS", "*").split(",")

app.add_middleware(
    CORSMiddleware,
    allow_origins=origins,
    allow_credentials="*" not in origins,
    allow_methods=["*"],
    allow_headers=["*"],
)

# --- Routers ---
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
