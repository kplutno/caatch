import uuid
from enum import Enum

from pydantic import NaiveDatetime
from sqlalchemy import UUID, Index
from sqlmodel import AutoString, Column, Field, SQLModel


class EntityType(str, Enum):
    person = "person"
    event = "event"
    place = "place"
    organization = "organization"


class EntityBase(SQLModel):
    name: str = Field(index=True)
    description: str | None = None
    occurred_at: NaiveDatetime | None = Field(default=None, nullable=True)
    external_id: str | None = Field(default=None, nullable=True)


class EntityCreate(EntityBase):
    type: EntityType


class EntityRead(EntityBase):
    id: uuid.UUID
    type: EntityType
    ingested_at: NaiveDatetime | None = None
    origin: str = "manual"


class Entity(EntityBase, table=True):
    __tablename__ = "entity"
    __table_args__ = (
        Index("ix_entity_type_name_id", "type", "name", "id"),
        Index("ix_entity_type_occurred_at_id", "type", "occurred_at", "id"),
        Index("ix_entity_external_id", "external_id"),
    )

    id: uuid.UUID = Field(
        default_factory=uuid.uuid4,
        sa_column=Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4),
    )
    type: EntityType = Field(sa_type=AutoString, index=True)
    ingested_at: NaiveDatetime | None = Field(default=None, nullable=True)
    origin: str = Field(default="manual", sa_type=AutoString)
