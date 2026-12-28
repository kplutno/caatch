import uuid

from sqlalchemy import UUID
from sqlmodel import Column, Field, SQLModel


class EventBase(SQLModel):
    name: str = Field(index=True)
    description: str | None = None


class EventCreate(EventBase):
    pass


class EventRead(EventBase):
    id: uuid.UUID
    type: str = "event"


class Event(EventBase, table=True):
    id: uuid.UUID = Field(
        default_factory=uuid.uuid4,
        sa_column=Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4),
    )
