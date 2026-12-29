"""Precomputed read-projection tables and async dirty-work queue for zero-cache, thin-API reads.

All heavy computation (embeddings, event clustering, cross-page article grouping,
link weights, smart MMR event ranking, and feed card materialization) runs offline/nearline
inside `caatch-pipelines` workers and writes into these read-optimized tables.

Interactive HTTP requests on `caatch-backend` then execute single primary-key / indexed
lookups (<5ms) with zero application caching and zero heavy inline compute.
"""

import uuid
from datetime import UTC, datetime

from pydantic import NaiveDatetime
from sqlalchemy import UUID, Index, Text
from sqlmodel import AutoString, Column, Field, SQLModel


def _utc_now_naive() -> datetime:
    return datetime.now(UTC).replace(tzinfo=None)


class DirtyWorkQueue(SQLModel, table=True):
    """Lightweight durable queue decoupling interactive API/admin writes from batch compute."""

    __tablename__ = "dirty_work_queue"
    __table_args__ = (
        Index("ix_dirty_queue_pending", "processed_at", "created_at"),
        Index("ix_dirty_queue_entity_reason", "entity_id", "reason", "processed_at"),
    )

    id: uuid.UUID = Field(
        default_factory=uuid.uuid4,
        sa_column=Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4),
    )
    entity_id: uuid.UUID | None = Field(
        default=None,
        sa_column=Column(UUID(as_uuid=True), nullable=True),
    )
    entity_type: str | None = Field(default=None, sa_type=AutoString, nullable=True)
    reason: str = Field(sa_type=AutoString)
    created_at: NaiveDatetime = Field(default_factory=_utc_now_naive)
    processed_at: NaiveDatetime | None = Field(default=None, nullable=True)


class PersonFeedProjection(SQLModel, table=True):
    """Precomputed feed card payload per Person (MMR-ranked top events + breakdown counts)."""

    __tablename__ = "person_feed_projection"
    __table_args__ = (Index("ix_person_feed_proj_updated", "updated_at"),)

    person_id: uuid.UUID = Field(
        sa_column=Column(UUID(as_uuid=True), primary_key=True),
    )
    top_events_json: str = Field(default="[]", sa_column=Column(Text, nullable=False))
    connection_breakdown_json: str = Field(
        default="{}", sa_column=Column(Text, nullable=False)
    )
    event_count: int = Field(default=0)
    updated_at: NaiveDatetime = Field(default_factory=_utc_now_naive)


class EventMentionProjection(SQLModel, table=True):
    """Pre-grouped cross-page article mentions per Event for zero-compute Event Details reads."""

    __tablename__ = "event_mention_projection"
    __table_args__ = (Index("ix_event_mention_proj_updated", "updated_at"),)

    event_id: uuid.UUID = Field(
        sa_column=Column(UUID(as_uuid=True), primary_key=True),
    )
    group_rank: int = Field(primary_key=True)
    canonical_connection_id: uuid.UUID = Field(
        sa_column=Column(UUID(as_uuid=True), nullable=False),
    )
    canonical_publication_id: uuid.UUID = Field(
        sa_column=Column(UUID(as_uuid=True), nullable=False),
    )
    article_copies_count: int = Field(default=1)
    payload_json: str = Field(sa_column=Column(Text, nullable=False))
    updated_at: NaiveDatetime = Field(default_factory=_utc_now_naive)


class PersonFeedScopeMeta(SQLModel, table=True):
    """Precomputed scope totals for the homepage People feed (zero runtime COUNT(*))."""

    __tablename__ = "person_feed_scope_meta"

    scope_key: str = Field(
        sa_column=Column(AutoString(24), primary_key=True),
    )
    total_count: int = Field(default=0)
    materialized_count: int = Field(default=0)
    updated_at: NaiveDatetime = Field(default_factory=_utc_now_naive)


class PersonFeedScopeRank(SQLModel, table=True):
    """Batch-materialized ranked homepage cards per scope (1 PK range scan, zero compute)."""

    __tablename__ = "person_feed_scope_rank"
    __table_args__ = (Index("ix_person_feed_scope_person", "person_id"),)

    scope_key: str = Field(
        sa_column=Column(AutoString(24), primary_key=True),
    )
    rank_order: int = Field(primary_key=True)
    person_id: uuid.UUID = Field(
        sa_column=Column(UUID(as_uuid=True), nullable=False),
    )
    payload_json: str = Field(sa_column=Column(Text, nullable=False))
    updated_at: NaiveDatetime = Field(default_factory=_utc_now_naive)


class AdminOverviewProjection(SQLModel, table=True):
    """1-row batch-precomputed graph & media distribution summary for instant `/api/admin/overview`."""

    __tablename__ = "admin_overview_projection"

    id: int = Field(default=1, primary_key=True)
    graph_json: str = Field(default="{}", sa_column=Column(Text, nullable=False))
    media_distribution_json: str = Field(
        default="{}", sa_column=Column(Text, nullable=False)
    )
    updated_at: NaiveDatetime = Field(default_factory=_utc_now_naive)
