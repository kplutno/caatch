"""Shared SQL-native CRUD, pagination, cursor, and time-filter helpers for Entity."""

import base64
import json
import math
import uuid
from datetime import datetime
from typing import TypeVar

from fastapi import HTTPException
from sqlalchemy import and_, delete, func, or_, tuple_
from sqlmodel import col, select
from sqlmodel.ext.asyncio.session import AsyncSession

from app.models.connection import Connection
from app.models.entity import Entity, EntityBase, EntityType
from app.models.pagination import PaginatedResponse
from app.models.source import SourceReference

TRead = TypeVar("TRead", bound=EntityBase)


def encode_cursor(name: str, entity_id: uuid.UUID) -> str:
    payload = json.dumps({"n": name, "i": str(entity_id)}).encode("utf-8")
    return base64.urlsafe_b64encode(payload).decode("ascii")


def decode_cursor(cursor: str) -> tuple[str, uuid.UUID]:
    try:
        raw = base64.urlsafe_b64decode(cursor.encode("ascii"))
        data = json.loads(raw.decode("utf-8"))
        return str(data["n"]), uuid.UUID(data["i"])
    except Exception as err:
        raise HTTPException(
            status_code=400, detail="Invalid pagination cursor"
        ) from err


async def create_typed_entity(
    session: AsyncSession,
    entity_type: EntityType,
    data: EntityBase,
) -> Entity:
    db_obj = Entity(
        type=entity_type,
        name=data.name,
        description=data.description,
        occurred_at=data.occurred_at,
        external_id=data.external_id,
        origin="manual",
    )
    session.add(db_obj)
    await session.commit()
    await session.refresh(db_obj)
    return db_obj


async def list_typed_entities(
    session: AsyncSession,
    entity_type: EntityType,
    read_cls: type[TRead],
    *,
    search: str | None = None,
    occurred_from: datetime | None = None,
    occurred_to: datetime | None = None,
    page: int = 1,
    page_size: int = 20,
    cursor: str | None = None,
) -> PaginatedResponse[TRead]:
    """SQL-native filtered listing supporting both offset and keyset cursor pagination."""
    conditions = [col(Entity.type) == entity_type]
    if search:
        conditions.append(col(Entity.name).ilike(f"%{search}%"))
    if occurred_from is not None:
        conditions.append(col(Entity.occurred_at) >= occurred_from)
    if occurred_to is not None:
        conditions.append(col(Entity.occurred_at) <= occurred_to)

    base_filter = and_(*conditions)

    total = (
        await session.exec(select(func.count()).select_from(Entity).where(base_filter))
    ).one()
    total_pages = max(1, math.ceil(total / page_size))

    stmt = select(Entity).where(base_filter)
    if cursor:
        after_name, after_id = decode_cursor(cursor)
        stmt = stmt.where(
            tuple_(col(Entity.name), col(Entity.id)) > (after_name, after_id)
        )
        stmt = stmt.order_by(col(Entity.name), col(Entity.id)).limit(page_size + 1)
        rows = list((await session.exec(stmt)).all())
        has_more = len(rows) > page_size
        sliced = rows[:page_size]
        next_cursor = (
            encode_cursor(sliced[-1].name, sliced[-1].id)
            if has_more and sliced
            else None
        )
    else:
        stmt = (
            stmt.order_by(col(Entity.name), col(Entity.id))
            .offset((page - 1) * page_size)
            .limit(page_size)
        )
        sliced = list((await session.exec(stmt)).all())
        has_more = page * page_size < total
        next_cursor = (
            encode_cursor(sliced[-1].name, sliced[-1].id)
            if has_more and sliced
            else None
        )

    items = [read_cls.model_validate(obj) for obj in sliced]
    return PaginatedResponse(
        items=items,
        total=total,
        page=page,
        page_size=page_size,
        total_pages=total_pages,
        next_cursor=next_cursor,
    )


async def get_typed_entity(
    session: AsyncSession,
    entity_type: EntityType,
    entity_id: uuid.UUID,
    label: str,
) -> Entity:
    db_obj = await session.get(Entity, entity_id)
    if not db_obj or db_obj.type != entity_type:
        raise HTTPException(status_code=404, detail=f"{label} not found")
    return db_obj


async def update_typed_entity(
    session: AsyncSession,
    entity_type: EntityType,
    entity_id: uuid.UUID,
    data: EntityBase,
    label: str,
) -> Entity:
    db_obj = await get_typed_entity(session, entity_type, entity_id, label)
    db_obj.name = data.name
    db_obj.description = data.description
    if data.occurred_at is not None:
        db_obj.occurred_at = data.occurred_at
    if data.external_id is not None:
        db_obj.external_id = data.external_id
    # Mark as manual so future automated ingestion refreshes preserve user edits
    db_obj.origin = "manual"

    session.add(db_obj)
    await session.commit()
    await session.refresh(db_obj)
    return db_obj


async def delete_typed_entity(
    session: AsyncSession,
    entity_type: EntityType,
    entity_id: uuid.UUID,
    label: str,
) -> dict[str, str]:
    db_obj = await get_typed_entity(session, entity_type, entity_id, label)

    # Cascade delete connections and provenance links in set-based SQL
    await session.exec(
        delete(Connection).where(
            or_(
                col(Connection.source_id) == entity_id,
                col(Connection.target_id) == entity_id,
            )
        )
    )
    await session.exec(
        delete(SourceReference).where(col(SourceReference.target_id) == entity_id)
    )
    await session.delete(db_obj)
    await session.commit()
    return {"message": f"{label} and associated connections deleted successfully"}
