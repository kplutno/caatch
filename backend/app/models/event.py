import uuid

from app.models.entity import EntityBase, EntityType


class EventCreate(EntityBase):
    pass


class EventRead(EntityBase):
    id: uuid.UUID
    type: EntityType = EntityType.event
    origin: str = "manual"
