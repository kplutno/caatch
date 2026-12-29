import math
import uuid
from datetime import datetime
from typing import Annotated, Any

from fastapi import APIRouter, Depends, Query
from sqlalchemy import and_, func
from sqlalchemy import select as sa_select
from sqlmodel import col
from sqlmodel.ext.asyncio.session import AsyncSession

from app.api._entity_crud import (
    SortOrder,
    create_typed_entity,
    delete_typed_entity,
    get_typed_entity,
    get_typed_entity_detail,
    list_entity_connections_paginated,
    list_typed_entities,
    update_typed_entity,
)
from app.database import get_session
from app.models.connection import Connection, ConnectionLabel
from app.models.entity import Entity, EntityType
from app.models.event import EventCreate, EventRead
from app.models.pagination import PaginatedResponse
from app.models.person import WeightedConnectionRead
from app.models.user import User
from app.services.security import require_moderator_or_admin

router = APIRouter(prefix="/api/events", tags=["events"])


@router.post("", response_model=EventRead)
async def create_event(
    event: EventCreate,
    session: Annotated[AsyncSession, Depends(get_session)],
    _actor: Annotated[User | None, Depends(require_moderator_or_admin)],
):
    return await create_typed_entity(session, EntityType.event, event)


@router.get("", response_model=PaginatedResponse[EventRead])
async def read_events(
    session: Annotated[AsyncSession, Depends(get_session)],
    search: str | None = None,
    scope: str | None = None,
    country: str | None = None,
    region: str | None = None,
    city: str | None = None,
    occurred_from: datetime | None = None,
    occurred_to: datetime | None = None,
    sort: Annotated[
        SortOrder, Query(description="Sort order: 'name' or 'freshness'")
    ] = "name",
    include_sources: Annotated[
        bool, Query(description="Include clickable provenance source links")
    ] = False,
    cursor: str | None = None,
    page: int = Query(default=1, ge=1, description="1-based page number"),
    page_size: int = Query(default=20, ge=1, le=200, description="Items per page"),
):
    return await list_typed_entities(
        session,
        EntityType.event,
        EventRead,
        search=search,
        scope=scope,
        country=country,
        region=region,
        city=city,
        occurred_from=occurred_from,
        occurred_to=occurred_to,
        sort=sort,
        include_sources=include_sources,
        page=page,
        page_size=page_size,
        cursor=cursor,
    )


@router.get("/{event_id}", response_model=EventRead)
async def read_event(
    event_id: uuid.UUID,
    session: Annotated[AsyncSession, Depends(get_session)],
    include_sources: Annotated[
        bool, Query(description="Include clickable provenance source links")
    ] = False,
    lang: Annotated[
        str | None,
        Query(
            max_length=12,
            description="Optional ISO-639-1 language code for localized Storyline title/description (defaults to English)",
        ),
    ] = None,
):
    return await get_typed_entity_detail(
        session,
        EntityType.event,
        event_id,
        EventRead,
        "Event",
        include_sources=include_sources,
        lang=lang,
    )


@router.get(
    "/{event_id}/subevents",
    response_model=PaginatedResponse[EventRead],
)
async def read_event_subevents(
    event_id: uuid.UUID,
    session: Annotated[AsyncSession, Depends(get_session)],
    person_id: Annotated[
        uuid.UUID | None,
        Query(
            description="Optional person UUID to show sub-events directly involving this person"
        ),
    ] = None,
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=15, ge=1, le=100),
):
    """Return SQL-paginated child sub-events grouped under a Storyline (single-query fast path)."""
    await get_typed_entity(session, EntityType.event, event_id, "Event")
    cond = and_(
        col(Entity.type) == EntityType.event,
        col(Entity.parent_event_id) == event_id,
    )
    offset = (page - 1) * page_size
    order_cols: list[Any] = [
        col(Entity.relevance_score).desc(),
        col(Entity.occurred_at).desc().nulls_last(),
        col(Entity.id).desc(),
    ]

    raw_rows: list[Any] = []
    if person_id is not None:
        person_stmt = (
            sa_select(Entity, func.count().over().label("total_cnt"))
            .join(
                Connection,
                and_(
                    col(Connection.target_id) == col(Entity.id),
                    col(Connection.source_id) == person_id,
                    col(Connection.label) == ConnectionLabel.ATTENDED.value,
                ),
            )
            .where(cond)
            .order_by(
                col(Connection.weight).desc(),
                col(Entity.relevance_score).desc(),
                col(Entity.occurred_at).desc().nulls_last(),
                col(Entity.id).desc(),
            )
            .offset(offset)
            .limit(page_size)
        )
        raw_rows = list((await session.execute(person_stmt)).all())

    if not raw_rows and (person_id is None or page == 1):
        all_stmt = (
            sa_select(Entity, func.count().over().label("total_cnt"))
            .where(cond)
            .order_by(*order_cols)
            .offset(offset)
            .limit(page_size)
        )
        raw_rows = list((await session.execute(all_stmt)).all())

    rows = [r[0] for r in raw_rows]
    total = int(raw_rows[0][1]) if raw_rows else 0
    return PaginatedResponse(
        items=[EventRead.model_validate(r) for r in rows],
        total=total,
        page=page,
        page_size=page_size,
        total_pages=max(1, math.ceil(total / page_size)),
    )


@router.get(
    "/{event_id}/publications",
    response_model=PaginatedResponse[WeightedConnectionRead],
)
async def read_event_publications(
    event_id: uuid.UUID,
    session: Annotated[AsyncSession, Depends(get_session)],
    include_sources: bool = False,
    group_duplicates: Annotated[
        bool,
        Query(
            description="Group identical or syndicated articles shared across different pages into one entry"
        ),
    ] = True,
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=20, ge=1, le=100),
):
    """Return SQL-paginated Publications (articles/posts) mentioning this event."""
    return await list_entity_connections_paginated(
        session,
        EntityType.event,
        event_id,
        "Event",
        counterpart_type=EntityType.publication,
        include_sources=include_sources,
        group_duplicate_articles=group_duplicates,
        page=page,
        page_size=page_size,
    )


@router.put("/{event_id}", response_model=EventRead)
async def update_event(
    event_id: uuid.UUID,
    event_data: EventCreate,
    session: Annotated[AsyncSession, Depends(get_session)],
    _actor: Annotated[User | None, Depends(require_moderator_or_admin)],
):
    return await update_typed_entity(
        session, EntityType.event, event_id, event_data, "Event"
    )


@router.delete("/{event_id}")
async def delete_event(
    event_id: uuid.UUID,
    session: Annotated[AsyncSession, Depends(get_session)],
    _actor: Annotated[User | None, Depends(require_moderator_or_admin)],
):
    return await delete_typed_entity(session, EntityType.event, event_id, "Event")
