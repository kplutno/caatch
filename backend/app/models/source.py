import uuid

from pydantic import NaiveDatetime
from sqlalchemy import UUID, Index
from sqlmodel import AutoString, Column, Field, SQLModel


class SourceReferenceBase(SQLModel):
    target_type: str = Field(sa_type=AutoString)
    target_id: uuid.UUID
    source_name: str = Field(sa_type=AutoString)
    external_id: str = Field(sa_type=AutoString)
    url: str = Field(sa_type=AutoString)
    title: str | None = None
    revision_id: str | None = None
    published_at: NaiveDatetime | None = Field(default=None, nullable=True)
    source_updated_at: NaiveDatetime | None = Field(default=None, nullable=True)
    fetched_at: NaiveDatetime


class SourceReference(SourceReferenceBase, table=True):
    __tablename__ = "source_reference"
    __table_args__ = (
        Index("ix_source_target", "target_type", "target_id"),
        Index("ix_source_lookup", "source_name", "external_id"),
        Index("ix_source_target_cov", "target_id", "source_name", "url"),
    )

    id: uuid.UUID = Field(
        default_factory=uuid.uuid4,
        sa_column=Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4),
    )
    target_id: uuid.UUID = Field(
        sa_column=Column(UUID(as_uuid=True), nullable=False),
    )


class SourceReferenceCreate(SourceReferenceBase):
    pass


class SourceReferenceRead(SourceReferenceBase):
    id: uuid.UUID
