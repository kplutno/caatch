"""Persistence models for permanent duplicate suppression (`entity_alias`) & pipeline audit (`pipeline_run`)."""

import uuid
from datetime import UTC, datetime

from pydantic import NaiveDatetime
from sqlalchemy import UUID, Index, Text
from sqlmodel import AutoString, Column, Field, SQLModel


def _utcnow_naive() -> datetime:
    return datetime.now(UTC).replace(tzinfo=None)


class EntityAlias(SQLModel, table=True):
    """Maps merged/deleted duplicate entity UUIDs to their canonical surviving UUID.

    Consulted by bulk loaders so re-ingesting or replaying historical Parquet snapshots
    never resurrects previously deduplicated entities and automatically redirects edges.
    """

    __tablename__ = "entity_alias"
    __table_args__ = (
        Index("ix_entity_alias_canonical", "canonical_id"),
        Index("ix_entity_alias_type", "entity_type"),
    )

    alias_id: uuid.UUID = Field(
        sa_column=Column(UUID(as_uuid=True), primary_key=True),
    )
    canonical_id: uuid.UUID = Field(
        sa_column=Column(UUID(as_uuid=True), nullable=False),
    )
    entity_type: str = Field(sa_type=AutoString)
    reason: str = Field(default="dedup_merge", sa_type=AutoString)
    merged_at: NaiveDatetime = Field(default_factory=_utcnow_naive)


class PipelineRun(SQLModel, table=True):
    """Audit log and execution state for backend analytical & quality pipelines."""

    __tablename__ = "pipeline_run"
    __table_args__ = (
        Index("ix_pipeline_run_name_started", "pipeline_name", "started_at"),
        Index("ix_pipeline_run_status", "status"),
    )

    id: uuid.UUID = Field(
        default_factory=uuid.uuid4,
        sa_column=Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4),
    )
    pipeline_name: str = Field(sa_type=AutoString, index=True)
    status: str = Field(default="running", sa_type=AutoString)
    started_at: NaiveDatetime = Field(default_factory=_utcnow_naive)
    finished_at: NaiveDatetime | None = Field(default=None, nullable=True)
    duration_ms: float | None = Field(default=None, nullable=True)
    summary_json: str | None = Field(
        default=None, sa_column=Column(Text, nullable=True)
    )
    error_message: str | None = Field(
        default=None, sa_column=Column(Text, nullable=True)
    )
    error_traceback: str | None = Field(
        default=None, sa_column=Column(Text, nullable=True)
    )
