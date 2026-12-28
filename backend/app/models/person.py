import uuid

from sqlalchemy import UUID
from sqlmodel import Column, Field, SQLModel


class PersonBase(SQLModel):
    name: str = Field(index=True)
    description: str | None = None


class PersonCreate(PersonBase):
    pass


class PersonRead(PersonBase):
    id: uuid.UUID
    type: str = "person"


class Person(PersonBase, table=True):
    id: uuid.UUID = Field(
        default_factory=uuid.uuid4,
        sa_column=Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4),
    )
