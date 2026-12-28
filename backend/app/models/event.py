import uuid

from pydantic import Field

from app.models.entity import EntityBase, EntityType
from app.models.source import SourceReferenceRead


class EventCreate(EntityBase):
    pass


class EventRead(EntityBase):
    id: uuid.UUID
    type: EntityType = EntityType.event
    origin: str = "manual"
    sources: list[SourceReferenceRead] = Field(default_factory=list)
