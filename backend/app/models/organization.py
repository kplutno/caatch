import uuid

from sqlalchemy import UUID
from sqlmodel import Column, Field, SQLModel


class OrganizationBase(SQLModel):
    name: str = Field(index=True)
    description: str | None = None


class OrganizationCreate(OrganizationBase):
    pass


class OrganizationRead(OrganizationBase):
    id: uuid.UUID
    type: str = "organization"


class Organization(OrganizationBase, table=True):
    id: uuid.UUID = Field(
        default_factory=uuid.uuid4,
        sa_column=Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4),
    )
