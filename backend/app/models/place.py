import uuid

from sqlalchemy import UUID
from sqlmodel import Column, Field, SQLModel


class PlaceBase(SQLModel):
    name: str = Field(index=True)
    description: str | None = None


class PlaceCreate(PlaceBase):
    pass


class PlaceRead(PlaceBase):
    id: uuid.UUID
    type: str = "place"


class Place(PlaceBase, table=True):
    id: uuid.UUID = Field(
        default_factory=uuid.uuid4,
        sa_column=Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4),
    )
