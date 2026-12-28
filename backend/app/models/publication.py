import uuid

from pydantic import Field

from app.models.entity import EntityBase, EntityType
from app.models.source import SourceReferenceRead


class PublicationCreate(EntityBase):
    pass


class PublicationRead(EntityBase):
    id: uuid.UUID
    type: EntityType = EntityType.publication
    origin: str = "manual"
    connection_count: int = 0
    relevance_score: float = 0.0
    sources: list[SourceReferenceRead] = Field(default_factory=list)
