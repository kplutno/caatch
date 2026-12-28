import uuid

from pydantic import BaseModel, Field, NaiveDatetime

from app.models.entity import EntityBase, EntityType
from app.models.source import SourceReferenceRead


class WeightedConnectionRead(BaseModel):
    id: uuid.UUID
    label: str
    description: str | None = None
    counterpart_id: uuid.UUID
    counterpart_name: str
    counterpart_type: EntityType
    counterpart_description: str | None = None
    counterpart_url: str | None = None
    counterpart_publisher: str | None = None
    counterpart_country_code: str | None = None
    counterpart_country_name: str | None = None
    counterpart_city: str | None = None
    counterpart_occurred_at: NaiveDatetime | None = None
    counterpart_ended_at: NaiveDatetime | None = None
    counterpart_published_at: NaiveDatetime | None = None
    counterpart_source_updated_at: NaiveDatetime | None = None
    start_time: NaiveDatetime | None = None
    end_time: NaiveDatetime | None = None
    effective_at: NaiveDatetime | None = None
    freshness: float
    weight: float
    is_ongoing: bool = False
    sources: list[SourceReferenceRead] = Field(default_factory=list)


class PersonCreate(EntityBase):
    pass


class PersonRead(EntityBase):
    id: uuid.UUID
    type: EntityType = EntityType.person
    origin: str = "manual"
    connection_count: int = 0
    relevance_score: float = 0.0
    connection_breakdown: dict[str, int] = Field(default_factory=dict)
    top_connections: list[WeightedConnectionRead] = Field(default_factory=list)
    sources: list[SourceReferenceRead] = Field(default_factory=list)
