import uuid
from enum import StrEnum

from pydantic import NaiveDatetime
from sqlalchemy import UUID, Index
from sqlmodel import AutoString, Column, Field, SQLModel


class EntityType(StrEnum):
    person = "person"
    event = "event"
    place = "place"
    organization = "organization"
    publication = "publication"


class EntityBase(SQLModel):
    name: str = Field(index=True)
    description: str | None = None
    url: str | None = Field(default=None, nullable=True)
    publisher: str | None = Field(default=None, nullable=True)
    media_leaning: str | None = Field(default=None, nullable=True)
    media_reliability: float | None = Field(default=None, nullable=True)
    media_hidden: bool = Field(default=False)
    country_code: str | None = Field(default=None, nullable=True, max_length=8)
    country_name: str | None = Field(default=None, nullable=True)
    region: str | None = Field(default=None, nullable=True)
    city: str | None = Field(default=None, nullable=True)
    latitude: float | None = Field(default=None, nullable=True)
    longitude: float | None = Field(default=None, nullable=True)
    place_kind: str | None = Field(default=None, nullable=True)
    occurred_at: NaiveDatetime | None = Field(default=None, nullable=True)
    ended_at: NaiveDatetime | None = Field(default=None, nullable=True)
    published_at: NaiveDatetime | None = Field(default=None, nullable=True)
    source_updated_at: NaiveDatetime | None = Field(default=None, nullable=True)
    external_id: str | None = Field(default=None, nullable=True)
    is_fictional: bool = Field(default=False)
    is_journalist: bool = Field(default=False)
    is_parent_event: bool = Field(default=False)
    parent_event_id: uuid.UUID | None = Field(default=None, nullable=True)
    event_size: str | None = Field(default=None, nullable=True, max_length=16)
    event_scope: str | None = Field(default=None, nullable=True, max_length=16)
    subevent_count: int = Field(default=0)
    i18n_json: str | None = Field(default=None, nullable=True)


class EntityCreate(EntityBase):
    type: EntityType


class EntityRead(EntityBase):
    id: uuid.UUID
    type: EntityType
    ingested_at: NaiveDatetime | None = None
    origin: str = "manual"
    connection_count: int = 0
    relevance_score: float = 0.0


class Entity(EntityBase, table=True):
    __tablename__ = "entity"
    __table_args__ = (
        Index("ix_entity_type_name_id", "type", "name", "id"),
        Index("ix_entity_type_occurred_at_id", "type", "occurred_at", "id"),
        Index(
            "ix_entity_type_score_id",
            "type",
            "relevance_score",
            "connection_count",
            "id",
        ),
        Index(
            "ix_entity_type_journ_score_id",
            "type",
            "is_journalist",
            "relevance_score",
            "connection_count",
            "id",
        ),
        Index(
            "ix_entity_type_country_city",
            "type",
            "country_code",
            "city",
            "relevance_score",
            "id",
        ),
        Index("ix_entity_external_id", "external_id"),
        Index("ix_entity_url", "url"),
        Index("ix_entity_published_at", "published_at"),
        Index(
            "ix_entity_parent_event_id",
            "parent_event_id",
            "relevance_score",
            "id",
        ),
        Index(
            "ix_entity_is_parent_event",
            "type",
            "is_parent_event",
            "occurred_at",
        ),
        Index(
            "ix_entity_person_missing_bio_conn",
            "type",
            "connection_count",
            "relevance_score",
            "id",
        ),
        Index(
            "ix_entity_pub_media_hidden",
            "type",
            "media_hidden",
            "published_at",
        ),
    )

    id: uuid.UUID = Field(
        default_factory=uuid.uuid4,
        sa_column=Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4),
    )
    type: EntityType = Field(sa_type=AutoString, index=True)
    ingested_at: NaiveDatetime | None = Field(default=None, nullable=True)
    origin: str = Field(default="manual", sa_type=AutoString)
    connection_count: int = Field(default=0)
    relevance_score: float = Field(default=0.0)
