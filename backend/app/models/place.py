import uuid

from pydantic import Field

from app.models.entity import EntityBase, EntityType
from app.models.source import SourceReferenceRead


class PlaceCreate(EntityBase):
    pass


class PlaceRead(EntityBase):
    id: uuid.UUID
    type: EntityType = EntityType.place
    origin: str = "manual"
    sources: list[SourceReferenceRead] = Field(default_factory=list)
