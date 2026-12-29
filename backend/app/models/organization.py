import uuid

from pydantic import Field

from app.models.entity import EntityBase, EntityType
from app.models.source import SourceReferenceRead


class OrganizationCreate(EntityBase):
    pass


class OrganizationRead(EntityBase):
    id: uuid.UUID
    type: EntityType = EntityType.organization
    origin: str = "manual"
    sources: list[SourceReferenceRead] = Field(default_factory=list)
