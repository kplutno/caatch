import uuid

from pydantic import BaseModel, Field, NaiveDatetime
from sqlalchemy import UUID, ForeignKey, Index, Text
from sqlmodel import AutoString, Column, SQLModel
from sqlmodel import Field as SqlField


class EntityVector(SQLModel, table=True):
    """Persisted compact L2-normalized hybrid feature vector for an entity."""

    __tablename__ = "entity_vector"
    __table_args__ = (
        Index("ix_entity_vector_version_updated", "vector_version", "updated_at"),
    )

    entity_id: uuid.UUID = SqlField(
        sa_column=Column(
            UUID(as_uuid=True),
            ForeignKey("entity.id", ondelete="CASCADE"),
            primary_key=True,
        )
    )
    vector_dim: int = SqlField(default=128)
    vector_json: str = SqlField(sa_column=Column(Text, nullable=False))
    norm: float = SqlField(default=1.0)
    feature_count: int = SqlField(default=0)
    vector_version: str = SqlField(default="hybrid_v1", sa_type=AutoString)
    updated_at: NaiveDatetime


class EntitySimilarity(SQLModel, table=True):
    """Precomputed Top-K similar entities with decomposable scores & explainable reasons."""

    __tablename__ = "entity_similarity"
    __table_args__ = (
        Index("ix_entity_similarity_source_score", "source_id", "score", "target_id"),
        Index("ix_entity_similarity_target_id", "target_id"),
    )

    source_id: uuid.UUID = SqlField(
        sa_column=Column(
            UUID(as_uuid=True),
            ForeignKey("entity.id", ondelete="CASCADE"),
            primary_key=True,
        )
    )
    target_id: uuid.UUID = SqlField(
        sa_column=Column(
            UUID(as_uuid=True),
            ForeignKey("entity.id", ondelete="CASCADE"),
            primary_key=True,
        )
    )
    score: float = SqlField(default=0.0)
    graph_score: float = SqlField(default=0.0)
    text_score: float = SqlField(default=0.0)
    geo_score: float = SqlField(default=0.0)
    shared_events: int = SqlField(default=0)
    shared_orgs: int = SqlField(default=0)
    shared_places: int = SqlField(default=0)
    reasons_json: str | None = SqlField(
        default=None, sa_column=Column(Text, nullable=True)
    )
    updated_at: NaiveDatetime


class SimilarPersonRead(BaseModel):
    """API schema for a similar person with decomposable similarity breakdown."""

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
    reasons: list[str] = Field(default_factory=list)
