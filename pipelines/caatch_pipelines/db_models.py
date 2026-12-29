"""Standalone SQLModel schema bindings, DB retry, & PipelineRun telemetry for `caatch_pipelines`.

Decouples batch pipelines completely from `backend/`: `caatch_pipelines` connects directly
to CockroachDB/PostgreSQL (or SQLite in unit tests) with zero imports from `backend/app`.
"""

from __future__ import annotations

import asyncio
import json
import random
import time
import traceback
import uuid
from collections.abc import Awaitable, Callable
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any, TypeVar

from pydantic import BaseModel, NaiveDatetime
from pydantic import Field as PydanticField
from sqlalchemy import UUID, Text
from sqlalchemy.exc import DBAPIError, OperationalError
from sqlalchemy.ext.asyncio import AsyncEngine, async_sessionmaker, create_async_engine
from sqlmodel import AutoString, Column, Field, SQLModel
from sqlmodel.ext.asyncio.session import AsyncSession

from caatch_pipelines.logging_utils import (
    emit_pipeline_run_log,
    pipeline_log_context,
    pipeline_logger,
)

T = TypeVar("T")

_RETRYABLE_MARKERS: tuple[str, ...] = (
    "40001",
    "serializationerror",
    "transactionretrywithprotorefresherror",
    "readwithinuncertaintyintervalerror",
    "read within uncertainty interval",
    "restart transaction",
    "retry_serializable",
    "abort_reason_pusher_aborted",
    "deadlock detected",
)


def _utc_now_naive() -> datetime:
    return datetime.now(UTC).replace(tzinfo=None)


# ── Core Graph Models ─────────────────────────────────────────────────────────


class EntityType(StrEnum):
    person = "person"
    event = "event"
    place = "place"
    organization = "organization"
    publication = "publication"


class ConnectionLabel(StrEnum):
    MEMBER_OF = "MEMBER_OF"
    ATTENDED = "ATTENDED"
    LOCATED_IN = "LOCATED_IN"
    MENTIONS = "MENTIONS"
    AUTHORED = "AUTHORED"
    PART_OF = "PART_OF"


ALLOWED_CONNECTIONS: dict[EntityType, dict[ConnectionLabel, set[EntityType]]] = {
    EntityType.person: {
        ConnectionLabel.MEMBER_OF: {EntityType.organization},
        ConnectionLabel.ATTENDED: {EntityType.event},
        ConnectionLabel.LOCATED_IN: {EntityType.place},
        ConnectionLabel.AUTHORED: {EntityType.publication},
    },
    EntityType.organization: {
        ConnectionLabel.LOCATED_IN: {EntityType.place},
    },
    EntityType.event: {
        ConnectionLabel.LOCATED_IN: {EntityType.place},
        ConnectionLabel.PART_OF: {EntityType.event},
    },
    EntityType.place: {
        ConnectionLabel.LOCATED_IN: {EntityType.place},
    },
    EntityType.publication: {
        ConnectionLabel.MENTIONS: {
            EntityType.person,
            EntityType.event,
            EntityType.organization,
            EntityType.place,
        },
        ConnectionLabel.LOCATED_IN: {EntityType.place},
    },
}


class Entity(SQLModel, table=True):
    __tablename__ = "entity"

    id: uuid.UUID = Field(
        default_factory=uuid.uuid4,
        sa_column=Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4),
    )
    type: EntityType = Field(sa_type=AutoString)
    name: str
    description: str | None = None
    url: str | None = None
    publisher: str | None = None
    media_leaning: str | None = None
    media_reliability: float | None = None
    media_hidden: bool = False
    country_code: str | None = None
    country_name: str | None = None
    region: str | None = None
    city: str | None = None
    latitude: float | None = None
    longitude: float | None = None
    place_kind: str | None = None
    occurred_at: NaiveDatetime | None = None
    ended_at: NaiveDatetime | None = None
    published_at: NaiveDatetime | None = None
    source_updated_at: NaiveDatetime | None = None
    external_id: str | None = None
    is_fictional: bool = False
    is_journalist: bool = False
    is_parent_event: bool = False
    parent_event_id: uuid.UUID | None = None
    event_size: str | None = None
    event_scope: str | None = None
    subevent_count: int = 0
    i18n_json: str | None = None
    ingested_at: NaiveDatetime | None = None
    origin: str = Field(default="manual", sa_type=AutoString)
    connection_count: int = 0
    relevance_score: float = 0.0


class Connection(SQLModel, table=True):
    __tablename__ = "connection"

    id: uuid.UUID = Field(
        default_factory=uuid.uuid4,
        sa_column=Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4),
    )
    source_id: uuid.UUID = Field(sa_column=Column(UUID(as_uuid=True), nullable=False))
    target_id: uuid.UUID = Field(sa_column=Column(UUID(as_uuid=True), nullable=False))
    source_type: str | None = Field(default=None, sa_type=AutoString, nullable=True)
    target_type: str | None = Field(default=None, sa_type=AutoString, nullable=True)
    effective_at: NaiveDatetime | None = None
    label: ConnectionLabel = Field(sa_type=AutoString)
    description: str | None = None
    start_time: NaiveDatetime | None = None
    end_time: NaiveDatetime | None = None
    origin: str = Field(default="manual", sa_type=AutoString)
    freshness: float = 0.5
    weight: float = 0.5
    smart_rank_score: float = 0.0
    weight_updated_at: NaiveDatetime | None = None


class SourceReference(SQLModel, table=True):
    __tablename__ = "source_reference"

    id: uuid.UUID = Field(
        default_factory=uuid.uuid4,
        sa_column=Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4),
    )
    target_type: str = Field(sa_type=AutoString)
    target_id: uuid.UUID = Field(sa_column=Column(UUID(as_uuid=True), nullable=False))
    source_name: str = Field(sa_type=AutoString)
    external_id: str = Field(sa_type=AutoString)
    url: str = Field(sa_type=AutoString)
    title: str | None = None
    revision_id: str | None = None
    published_at: NaiveDatetime | None = None
    source_updated_at: NaiveDatetime | None = None
    fetched_at: NaiveDatetime = Field(default_factory=_utc_now_naive)


class EntityAlias(SQLModel, table=True):
    __tablename__ = "entity_alias"

    alias_id: uuid.UUID = Field(sa_column=Column(UUID(as_uuid=True), primary_key=True))
    canonical_id: uuid.UUID = Field(
        sa_column=Column(UUID(as_uuid=True), nullable=False)
    )
    entity_type: str = Field(sa_type=AutoString)
    reason: str = Field(default="dedup_merge", sa_type=AutoString)
    merged_at: NaiveDatetime = Field(default_factory=_utc_now_naive)


class PipelineRun(SQLModel, table=True):
    __tablename__ = "pipeline_run"

    id: uuid.UUID = Field(
        default_factory=uuid.uuid4,
        sa_column=Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4),
    )
    pipeline_name: str = Field(sa_type=AutoString)
    status: str = Field(default="running", sa_type=AutoString)
    started_at: NaiveDatetime = Field(default_factory=_utc_now_naive)
    finished_at: NaiveDatetime | None = None
    duration_ms: float | None = None
    summary_json: str | None = Field(
        default=None, sa_column=Column(Text, nullable=True)
    )
    error_message: str | None = Field(
        default=None, sa_column=Column(Text, nullable=True)
    )
    error_traceback: str | None = Field(
        default=None, sa_column=Column(Text, nullable=True)
    )


class EntityVector(SQLModel, table=True):
    __tablename__ = "entity_vector"

    entity_id: uuid.UUID = Field(sa_column=Column(UUID(as_uuid=True), primary_key=True))
    vector_dim: int = 128
    vector_json: str = Field(sa_column=Column(Text, nullable=False))
    norm: float = 1.0
    feature_count: int = 0
    vector_version: str = Field(default="v1", sa_type=AutoString)
    updated_at: NaiveDatetime = Field(default_factory=_utc_now_naive)


class EntitySimilarity(SQLModel, table=True):
    __tablename__ = "entity_similarity"

    source_id: uuid.UUID = Field(sa_column=Column(UUID(as_uuid=True), primary_key=True))
    target_id: uuid.UUID = Field(sa_column=Column(UUID(as_uuid=True), primary_key=True))
    score: float
    graph_score: float = 0.0
    text_score: float = 0.0
    geo_score: float = 0.0
    shared_events: int = 0
    shared_orgs: int = 0
    shared_places: int = 0
    reasons_json: str | None = Field(
        default=None, sa_column=Column(Text, nullable=True)
    )
    updated_at: NaiveDatetime = Field(default_factory=_utc_now_naive)


class PoliticalLeaning(StrEnum):
    LEFT = "left"
    CENTER_LEFT = "center_left"
    CENTER = "center"
    CENTER_RIGHT = "center_right"
    RIGHT = "right"
    UNKNOWN = "unknown"


class ReliabilityTier(StrEnum):
    HIGH = "high"
    MEDIUM = "medium"
    LOW = "low"
    UNRATED = "unrated"


class MediaOutlet(SQLModel, table=True):
    __tablename__ = "media_outlet"

    domain: str = Field(sa_column=Column(AutoString(128), primary_key=True))
    name: str
    aliases_csv: str | None = None
    country_code: str | None = None
    political_leaning: PoliticalLeaning = Field(
        default=PoliticalLeaning.UNKNOWN, sa_type=AutoString
    )
    leaning_score: float = 0.0
    reliability_tier: ReliabilityTier = Field(
        default=ReliabilityTier.UNRATED, sa_type=AutoString
    )
    reliability_score: float = 0.5
    is_state_media: bool = False
    is_visible: bool = True
    is_filtered_out: bool = False
    publication_count: int = 0
    human_verified: bool = False
    notes: str | None = None
    updated_at: NaiveDatetime = Field(default_factory=_utc_now_naive)


class GeoScopeConfig(SQLModel, table=True):
    __tablename__ = "geo_scope"

    scope_key: str = Field(sa_column=Column(AutoString(32), primary_key=True))
    label: str = Field(sa_type=AutoString(80))
    country_codes_csv: str = Field(default="", sa_type=AutoString)
    human_verified: bool = False
    updated_at: NaiveDatetime = Field(default_factory=_utc_now_naive)


class WeightPolicyConfig(SQLModel, table=True):
    __tablename__ = "weight_policy"

    policy_key: str = Field(sa_column=Column(AutoString(64), primary_key=True))
    source_type: str = Field(sa_type=AutoString(24))
    label: str = Field(sa_type=AutoString(32))
    target_type: str = Field(sa_type=AutoString(24))
    base_weight: float = 1.0
    decay_scale_hours: float = 720.0
    secondary_scale_hours: float | None = None
    fast_weight: float = 1.0
    decay_shift: float = 2.0
    min_freshness: float = 0.05
    unknown_freshness: float = 0.10
    ongoing_freshness: float | None = None
    human_verified: bool = False
    updated_at: NaiveDatetime = Field(default_factory=_utc_now_naive)


class AdminOverviewProjection(SQLModel, table=True):
    __tablename__ = "admin_overview_projection"

    id: int = Field(default=1, primary_key=True)
    graph_json: str = Field(default="{}", sa_column=Column(Text, nullable=False))
    media_distribution_json: str = Field(
        default="{}", sa_column=Column(Text, nullable=False)
    )
    updated_at: NaiveDatetime = Field(default_factory=_utc_now_naive)


class SimilarPersonRead(BaseModel):
    id: uuid.UUID
    name: str
    description: str | None = None
    score: float
    graph_score: float = 0.0
    text_score: float = 0.0
    geo_score: float = 0.0
    shared_events: int = 0
    shared_orgs: int = 0
    shared_places: int = 0
    reasons: list[str] = PydanticField(default_factory=list)


class PersonDuplicateCandidate(SQLModel, table=True):
    __tablename__ = "person_duplicate_candidate"

    id: uuid.UUID = Field(
        default_factory=uuid.uuid4,
        sa_column=Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4),
    )
    person_a_id: uuid.UUID = Field(sa_column=Column(UUID(as_uuid=True), nullable=False))
    person_b_id: uuid.UUID = Field(sa_column=Column(UUID(as_uuid=True), nullable=False))
    similarity_score: float = 0.0
    description_similarity: float = 0.0
    name_similarity: float = 0.0
    shared_neighbors: int = 0
    match_reasons_json: str = Field(
        default="[]", sa_column=Column(Text, nullable=False)
    )
    status: str = Field(default="pending", sa_type=AutoString)
    merged_into_id: uuid.UUID | None = Field(
        default=None, sa_column=Column(UUID(as_uuid=True), nullable=True)
    )
    reviewed_by_email: str | None = Field(default=None, sa_type=AutoString)
    reviewed_at: NaiveDatetime | None = None
    created_at: NaiveDatetime = Field(default_factory=_utc_now_naive)


class DirtyWorkQueue(SQLModel, table=True):
    __tablename__ = "dirty_work_queue"

    id: uuid.UUID = Field(
        default_factory=uuid.uuid4,
        sa_column=Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4),
    )
    entity_id: uuid.UUID | None = Field(
        default=None, sa_column=Column(UUID(as_uuid=True), nullable=True)
    )
    entity_type: str | None = Field(default=None, sa_type=AutoString, nullable=True)
    reason: str = Field(sa_type=AutoString)
    created_at: NaiveDatetime = Field(default_factory=_utc_now_naive)
    processed_at: NaiveDatetime | None = None


class PersonFeedProjection(SQLModel, table=True):
    __tablename__ = "person_feed_projection"

    person_id: uuid.UUID = Field(sa_column=Column(UUID(as_uuid=True), primary_key=True))
    top_events_json: str = Field(default="[]", sa_column=Column(Text, nullable=False))
    connection_breakdown_json: str = Field(
        default="{}", sa_column=Column(Text, nullable=False)
    )
    event_count: int = 0
    updated_at: NaiveDatetime = Field(default_factory=_utc_now_naive)


class EventMentionProjection(SQLModel, table=True):
    __tablename__ = "event_mention_projection"

    event_id: uuid.UUID = Field(sa_column=Column(UUID(as_uuid=True), primary_key=True))
    group_rank: int = Field(primary_key=True)
    canonical_connection_id: uuid.UUID = Field(
        sa_column=Column(UUID(as_uuid=True), nullable=False)
    )
    canonical_publication_id: uuid.UUID = Field(
        sa_column=Column(UUID(as_uuid=True), nullable=False)
    )
    article_copies_count: int = 1
    payload_json: str = Field(sa_column=Column(Text, nullable=False))
    updated_at: NaiveDatetime = Field(default_factory=_utc_now_naive)


class PersonFeedScopeMeta(SQLModel, table=True):
    __tablename__ = "person_feed_scope_meta"

    scope_key: str = Field(sa_column=Column(AutoString(24), primary_key=True))
    total_count: int = 0
    materialized_count: int = 0
    updated_at: NaiveDatetime = Field(default_factory=_utc_now_naive)


class PersonFeedScopeRank(SQLModel, table=True):
    __tablename__ = "person_feed_scope_rank"

    scope_key: str = Field(sa_column=Column(AutoString(24), primary_key=True))
    rank_order: int = Field(primary_key=True)
    person_id: uuid.UUID = Field(sa_column=Column(UUID(as_uuid=True), nullable=False))
    payload_json: str = Field(sa_column=Column(Text, nullable=False))
    updated_at: NaiveDatetime = Field(default_factory=_utc_now_naive)


# ── Engine, Retry, & ECS Pipeline Telemetry ───────────────────────────────────


def create_pipeline_engine(database_url: str) -> AsyncEngine:
    url = database_url
    if url.startswith("cockroachdb://"):
        url = url.replace("cockroachdb://", "cockroachdb+asyncpg://", 1)
    elif url.startswith("postgresql://"):
        url = url.replace("postgresql://", "postgresql+asyncpg://", 1)
    if url.startswith("sqlite"):
        return create_async_engine(url, echo=False)
    return create_async_engine(
        url,
        echo=False,
        pool_size=4,
        max_overflow=4,
        pool_timeout=10.0,
        pool_pre_ping=True,
        pool_recycle=1800,
        connect_args={
            "timeout": 10.0,
            "command_timeout": 90.0,
            "server_settings": {
                "application_name": "caatch-pipelines",
            },
        },
    )


def create_pipeline_session_factory(
    engine: AsyncEngine,
) -> async_sessionmaker[AsyncSession]:
    return async_sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)


def is_retryable_db_error(exc: BaseException) -> bool:
    if not isinstance(exc, (OperationalError, DBAPIError)):
        return False
    msg = str(exc).lower()
    if any(marker in msg for marker in _RETRYABLE_MARKERS):
        return True
    orig = getattr(exc, "orig", None)
    sqlstate = getattr(orig, "sqlstate", None) or getattr(orig, "pgcode", None)
    return str(sqlstate) in {"40001", "40P01"}


async def run_with_db_retry(
    session: AsyncSession,
    operation: Callable[[], Awaitable[T]],
    *,
    max_attempts: int = 5,
    base_delay_seconds: float = 0.15,
    max_delay_seconds: float = 3.0,
) -> T:
    for attempt in range(1, max(1, max_attempts) + 1):
        try:
            return await operation()
        except (OperationalError, DBAPIError) as exc:
            if not is_retryable_db_error(exc) or attempt >= max_attempts:
                raise
            await session.rollback()
            delay = min(max_delay_seconds, base_delay_seconds * (2 ** (attempt - 1)))
            wait_s = delay + random.uniform(0.0, delay * 0.35)
            pipeline_logger.warning(
                "CockroachDB retry %d/%d in %.2fs: %s",
                attempt,
                max_attempts,
                wait_s,
                str(exc)[:200],
            )
            await asyncio.sleep(wait_s)
    raise RuntimeError("Exhausted DB retry attempts")  # pragma: no cover


def emit_ecs_pipeline_log(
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
    emit_pipeline_run_log(
        pipeline_name,
        run_id=run_id,
        stage=stage,
        stats=stats,
        status=status,
        error_type=error_type,
        error_message=error_message,
        error_traceback=error_traceback,
    )


async def record_pipeline_run(
    session: AsyncSession,
    pipeline_name: str,
    operation: Callable[[], Awaitable[dict[str, Any]]],
    *,
    retry_on_conflict: bool = True,
    suppress_errors: bool = False,
) -> dict[str, Any]:
    """Execute a batch job with CockroachDB retry, persist `PipelineRun`, and emit non-blocking ECS logs."""
    t0 = time.perf_counter()
    run = PipelineRun(
        pipeline_name=pipeline_name,
        status="running",
        started_at=_utc_now_naive(),
    )
    session.add(run)
    await session.commit()
    await session.refresh(run)
    run_id = run.id

    with pipeline_log_context(pipeline_name, run_id=str(run_id)):
        pipeline_logger.info("Starting pipeline %s (run_id=%s)", pipeline_name, run_id)
        try:
            result = (
                await run_with_db_retry(session, operation)
                if retry_on_conflict
                else await operation()
            )
            duration_ms = round((time.perf_counter() - t0) * 1000.0, 2)

            async def _mark_ok() -> None:
                persisted = await session.get(PipelineRun, run_id)
                if persisted is not None:
                    persisted.status = "succeeded"
                    persisted.finished_at = _utc_now_naive()
                    persisted.duration_ms = duration_ms
                    persisted.summary_json = json.dumps(result, default=str)[:8000]
                    session.add(persisted)
                    await session.commit()

            await run_with_db_retry(session, _mark_ok)
            emit_ecs_pipeline_log(
                pipeline_name,
                run_id=str(run_id),
                stats={**result, "duration_ms": duration_ms},
                status="succeeded",
            )
            return result
        except Exception as exc:
            await session.rollback()
            duration_ms = round((time.perf_counter() - t0) * 1000.0, 2)
            err_text = f"{type(exc).__name__}: {exc}"[:2000]
            tb_text = traceback.format_exc()[-8000:]

            async def _mark_fail() -> None:
                persisted = await session.get(PipelineRun, run_id)
                if persisted is not None:
                    persisted.status = "failed"
                    persisted.finished_at = _utc_now_naive()
                    persisted.duration_ms = duration_ms
                    persisted.error_message = err_text
                    persisted.error_traceback = tb_text
                    session.add(persisted)
                    await session.commit()

            await run_with_db_retry(session, _mark_fail)
            emit_ecs_pipeline_log(
                pipeline_name,
                run_id=str(run_id),
                stats={"duration_ms": duration_ms, "error": err_text},
                status="failed",
                error_type=type(exc).__name__,
                error_message=err_text,
                error_traceback=tb_text,
            )
            if suppress_errors:
                return {"status": "failed", "run_id": str(run_id), "error": err_text}
            raise
