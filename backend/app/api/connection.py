import math
import uuid
from typing import Annotated

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy import delete
from sqlmodel import col, func, select
from sqlmodel.ext.asyncio.session import AsyncSession

from app.database import get_session
from app.models.connection import (
    ALLOWED_CONNECTIONS,
    Connection,
    ConnectionCreate,
    ConnectionLabel,
    ConnectionRead,
    get_entity_by_id,
)
from app.models.entity import EntityType
from app.models.pagination import PaginatedResponse
from app.models.source import SourceReference
from app.models.user import User
from app.services.dirty_queue import enqueue_dirty_work
from app.services.security import require_moderator_or_admin

router = APIRouter(prefix="/api/connections")


@router.get("/rules")
async def get_connection_rules():
    # Format rules nicely for the frontend: source_type -> label -> list of target_types
    return ALLOWED_CONNECTIONS


@router.post("", response_model=ConnectionRead)
async def create_connection(
    connection: ConnectionCreate,
    session: Annotated[AsyncSession, Depends(get_session)],
    _actor: Annotated[User | None, Depends(require_moderator_or_admin)],
):
    # Validate entities exist
    source = await get_entity_by_id(session, connection.source_id)
    target = await get_entity_by_id(session, connection.target_id)
    if not source or not target:
        raise HTTPException(
            status_code=400, detail="Source or target entity does not exist"
        )

    # Perform connection validation based on entity types and connection label
    source_rules = ALLOWED_CONNECTIONS.get(source.type)
    if not source_rules or connection.label not in source_rules:
        raise HTTPException(
            status_code=400,
            detail=f"Connections of type '{connection.label}' are not allowed originating from a '{source.type}' entity.",
        )

    allowed_targets = source_rules[connection.label]
    if target.type not in allowed_targets:
        raise HTTPException(
            status_code=400,
            detail=f"Connections of type '{connection.label}' from '{source.type}' to '{target.type}' are not allowed. Allowed targets: {', '.join([t.value for t in allowed_targets])}.",
        )

    # Normalize empty strings to None
    if connection.start_time == "":
        connection.start_time = None
    if connection.end_time == "":
        connection.end_time = None

    temporal_labels = {
        ConnectionLabel.MEMBER_OF.value,
    }
    label_str = getattr(connection.label, "value", connection.label)

    if label_str not in temporal_labels and (
        connection.start_time is not None or connection.end_time is not None
    ):
        raise HTTPException(
            status_code=400,
            detail=f"Time information is not allowed for connection label '{label_str}'.",
        )

    db_connection = Connection.model_validate(connection)
    db_connection.source_type = str(getattr(source.type, "value", source.type))
    db_connection.target_type = str(getattr(target.type, "value", target.type))
    db_connection.effective_at = (
        db_connection.end_time
        or db_connection.start_time
        or target.ended_at
        or target.published_at
        or target.occurred_at
        or source.ended_at
        or source.published_at
        or source.occurred_at
    )
    session.add(db_connection)
    await session.commit()
    await session.refresh(db_connection)
    # Decoupled nearline precompute: enqueue touched endpoints for ingestion worker
    # instead of running synchronous weight recomputation or embedding clustering inline.
    await enqueue_dirty_work(
        session,
        reason="connection_changed",
        entity_ids=[db_connection.source_id, db_connection.target_id],
        commit=False,
    )
    if (
        source.type == EntityType.publication
        and db_connection.label == ConnectionLabel.MENTIONS
    ):
        await enqueue_dirty_work(
            session,
            reason="publication_created",
            entity_ids=[db_connection.source_id],
            entity_type=EntityType.publication.value,
            commit=False,
        )
    await session.commit()
    return db_connection


@router.get("", response_model=PaginatedResponse[ConnectionRead])
async def read_connections(
    session: Annotated[AsyncSession, Depends(get_session)],
    page: int = Query(default=1, ge=1, description="1-based page number"),
    page_size: int = Query(default=20, ge=1, le=200, description="Items per page"),
):
    total = (await session.exec(select(func.count()).select_from(Connection))).one()
    total_pages = max(1, math.ceil(total / page_size))

    statement = (
        select(Connection)
        .order_by(col(Connection.id))
        .offset((page - 1) * page_size)
        .limit(page_size)
    )
    result = await session.exec(statement)

    return PaginatedResponse(
        items=list(result.all()),
        total=total,
        page=page,
        page_size=page_size,
        total_pages=total_pages,
    )


@router.delete("/{connection_id}")
async def delete_connection(
    connection_id: uuid.UUID,
    session: Annotated[AsyncSession, Depends(get_session)],
    _actor: Annotated[User | None, Depends(require_moderator_or_admin)],
):
    db_connection = await session.get(Connection, connection_id)
    if not db_connection:
        raise HTTPException(status_code=404, detail="Connection not found")
    affected_ids = [db_connection.source_id, db_connection.target_id]
    await session.exec(
        delete(SourceReference).where(col(SourceReference.target_id) == connection_id)
    )
    await session.delete(db_connection)
    await session.commit()
    await enqueue_dirty_work(
        session,
        reason="connection_changed",
        entity_ids=affected_ids,
    )
    return {"message": "Connection deleted successfully"}
