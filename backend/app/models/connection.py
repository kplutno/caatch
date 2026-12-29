import uuid
from enum import StrEnum

from pydantic import NaiveDatetime
from sqlalchemy import UUID, ForeignKey, Index
from sqlmodel import AutoString, Column, Field, SQLModel, col, select
from sqlmodel.ext.asyncio.session import AsyncSession

from app.models.entity import Entity, EntityRead, EntityType


class ConnectionLabel(StrEnum):
    MEMBER_OF = "MEMBER_OF"
    LOCATED_IN = "LOCATED_IN"
    ATTENDED = "ATTENDED"
    MENTIONS = "MENTIONS"
    AUTHORED = "AUTHORED"
    PART_OF = "PART_OF"


ALLOWED_CONNECTIONS = {
    EntityType.person: {
        ConnectionLabel.LOCATED_IN: [EntityType.place],
        ConnectionLabel.MEMBER_OF: [EntityType.organization],
        ConnectionLabel.ATTENDED: [EntityType.event],
        ConnectionLabel.AUTHORED: [EntityType.publication],
    },
    EntityType.organization: {
        ConnectionLabel.LOCATED_IN: [EntityType.place],
    },
    EntityType.event: {
        ConnectionLabel.LOCATED_IN: [EntityType.place],
        ConnectionLabel.PART_OF: [EntityType.event],
    },
    EntityType.place: {
        ConnectionLabel.LOCATED_IN: [EntityType.place],
    },
    EntityType.publication: {
        ConnectionLabel.MENTIONS: [
            EntityType.event,
            EntityType.person,
            EntityType.organization,
            EntityType.place,
        ],
        ConnectionLabel.LOCATED_IN: [EntityType.place],
    },
}


class ConnectionBase(SQLModel):
    model_config = {"use_enum_values": True}

    source_id: uuid.UUID
    target_id: uuid.UUID
    label: ConnectionLabel = Field(sa_type=AutoString, index=True)
    description: str | None = None
    start_time: NaiveDatetime | None = Field(default=None, nullable=True)
    end_time: NaiveDatetime | None = Field(default=None, nullable=True)


class Connection(ConnectionBase, table=True):
    __tablename__ = "connection"
    __table_args__ = (
        Index("ix_connection_source_target_label", "source_id", "target_id", "label"),
        Index("ix_connection_target_source_label", "target_id", "source_id", "label"),
        Index("ix_connection_weight_updated_at", "weight_updated_at", "id"),
        Index(
            "ix_conn_src_all",
            "source_id",
            "weight",
            "freshness",
            "effective_at",
            "id",
        ),
        Index(
            "ix_conn_dst_all",
            "target_id",
            "weight",
            "freshness",
            "effective_at",
            "id",
        ),
        Index(
            "ix_conn_src_fast",
            "source_id",
            "target_type",
            "weight",
            "freshness",
            "effective_at",
            "id",
        ),
        Index(
            "ix_conn_dst_fast",
            "target_id",
            "source_type",
            "weight",
            "freshness",
            "effective_at",
            "id",
        ),
        Index(
            "ix_conn_src_smart",
            "source_id",
            "target_type",
            "smart_rank_score",
            "effective_at",
            "id",
        ),
    )

    id: uuid.UUID = Field(
        default_factory=uuid.uuid4,
        sa_column=Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4),
    )
    source_id: uuid.UUID = Field(
        sa_column=Column(
            UUID(as_uuid=True),
            ForeignKey("entity.id", ondelete="CASCADE"),
            nullable=False,
        )
    )
    target_id: uuid.UUID = Field(
        sa_column=Column(
            UUID(as_uuid=True),
            ForeignKey("entity.id", ondelete="CASCADE"),
            nullable=False,
        )
    )
    source_type: str | None = Field(default=None, sa_type=AutoString, max_length=24)
    target_type: str | None = Field(default=None, sa_type=AutoString, max_length=24)
    effective_at: NaiveDatetime | None = Field(default=None, nullable=True)
    origin: str = Field(default="manual", sa_type=AutoString)
    freshness: float = Field(default=0.0)
    weight: float = Field(default=0.0)
    smart_rank_score: float = Field(default=0.0)
    weight_updated_at: NaiveDatetime | None = Field(default=None, nullable=True)


class ConnectionCreate(ConnectionBase):
    pass


class ConnectionRead(ConnectionBase):
    id: uuid.UUID
    origin: str = "manual"
    freshness: float = 0.0
    weight: float = 0.0
    weight_updated_at: NaiveDatetime | None = None


async def get_entity_by_id(
    session: AsyncSession, entity_id: uuid.UUID
) -> EntityRead | None:
    db_obj = await session.get(Entity, entity_id)
    if not db_obj:
        return None
    return EntityRead.model_validate(db_obj)


async def get_entities_by_ids(
    session: AsyncSession, entity_ids: list[uuid.UUID]
) -> list[EntityRead]:
    if not entity_ids:
        return []
    stmt = select(Entity).where(col(Entity.id).in_(entity_ids))
    res = await session.exec(stmt)
    return [EntityRead.model_validate(db_obj) for db_obj in res.all()]
