import uuid

from app.models.entity import EntityBase, EntityType


class PersonCreate(EntityBase):
    pass


class PersonRead(EntityBase):
    id: uuid.UUID
    type: EntityType = EntityType.person
    origin: str = "manual"
