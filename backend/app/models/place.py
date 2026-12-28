import uuid

from app.models.entity import EntityBase, EntityType


class PlaceCreate(EntityBase):
    pass


class PlaceRead(EntityBase):
    id: uuid.UUID
    type: EntityType = EntityType.place
    origin: str = "manual"
