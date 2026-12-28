import uuid
from enum import Enum
from typing import Any

from pydantic import NaiveDatetime
from sqlalchemy import UUID
from sqlmodel import AutoString, Column, Field, SQLModel, col, select
from sqlmodel.ext.asyncio.session import AsyncSession

from app.models.event import Event
from app.models.organization import Organization
from app.models.person import Person
from app.models.place import Place


class EntityType(str, Enum):
    person = "person"
    event = "event"
    place = "place"
    organization = "organization"


class EntityRead(SQLModel):
    id: uuid.UUID
    name: str
    type: EntityType
    description: str | None = None


class ConnectionLabel(str, Enum):
    MEMBER_OF = "MEMBER_OF"
    LOCATED_IN = "LOCATED_IN"
    ATTENDED = "ATTENDED"


ALLOWED_CONNECTIONS = {
    EntityType.person: {
        ConnectionLabel.LOCATED_IN: [EntityType.place],
        ConnectionLabel.MEMBER_OF: [EntityType.organization],
        ConnectionLabel.ATTENDED: [EntityType.event],
    },
    EntityType.organization: {
        ConnectionLabel.LOCATED_IN: [EntityType.place],
    },
    EntityType.event: {
        ConnectionLabel.LOCATED_IN: [EntityType.place],
    },
    EntityType.place: {
        ConnectionLabel.LOCATED_IN: [EntityType.place],
    },
}


class ConnectionBase(SQLModel):
    model_config = {"use_enum_values": True}

    source_id: uuid.UUID = Field(index=True)
    target_id: uuid.UUID = Field(index=True)
    label: ConnectionLabel = Field(sa_type=AutoString, index=True)
    description: str | None = None
    start_time: NaiveDatetime | None = Field(default=None, nullable=True)
    end_time: NaiveDatetime | None = Field(default=None, nullable=True)


class Connection(ConnectionBase, table=True):
    id: uuid.UUID = Field(
        default_factory=uuid.uuid4,
        sa_column=Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4),
    )


class ConnectionCreate(ConnectionBase):
    pass


class ConnectionRead(ConnectionBase):
    id: uuid.UUID


async def get_entity_by_id(
    session: AsyncSession, entity_id: uuid.UUID
) -> EntityRead | None:
    for model, et in [
        (Person, EntityType.person),
        (Event, EntityType.event),
        (Place, EntityType.place),
        (Organization, EntityType.organization),
    ]:
        db_obj: Any = await session.get(model, entity_id)
        if db_obj:
            return EntityRead(
                id=db_obj.id, name=db_obj.name, type=et, description=db_obj.description
            )
    return None


async def get_entities_by_ids(
    session: AsyncSession, entity_ids: list[uuid.UUID]
) -> list[EntityRead]:
    if not entity_ids:
        return []
    results = []
    for model, et in [
        (Person, EntityType.person),
        (Event, EntityType.event),
        (Place, EntityType.place),
        (Organization, EntityType.organization),
    ]:
        stmt = select(model).where(col(model.id).in_(entity_ids))  # type: ignore
        res = await session.exec(stmt)
        for db_obj in res.all():
            db_obj_any: Any = db_obj
            results.append(
                EntityRead(
                    id=db_obj_any.id,
                    name=db_obj_any.name,
                    type=et,
                    description=db_obj_any.description,
                )
            )
    return results
