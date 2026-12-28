import uuid

from app.models.entity import EntityBase, EntityType


class OrganizationCreate(EntityBase):
    pass


class OrganizationRead(EntityBase):
    id: uuid.UUID
    type: EntityType = EntityType.organization
    origin: str = "manual"
