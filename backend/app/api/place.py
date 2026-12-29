import uuid
from datetime import datetime
from typing import Annotated

from fastapi import APIRouter, Depends, Query
from sqlmodel.ext.asyncio.session import AsyncSession

from app.api._entity_crud import (
    create_typed_entity,
    delete_typed_entity,
    get_typed_entity_detail,
    list_entity_connections_paginated,
    list_typed_entities,
    update_typed_entity,
)
from app.database import get_session
from app.models.entity import EntityType
from app.models.pagination import PaginatedResponse
from app.models.person import WeightedConnectionRead
from app.models.place import PlaceCreate, PlaceRead
from app.models.user import User
from app.services.security import require_moderator_or_admin

router = APIRouter(prefix="/api/places", tags=["places"])


@router.post("", response_model=PlaceRead)
async def create_place(
    place: PlaceCreate,
    session: Annotated[AsyncSession, Depends(get_session)],
    _actor: Annotated[User | None, Depends(require_moderator_or_admin)],
):
    return await create_typed_entity(session, EntityType.place, place)


@router.get("", response_model=PaginatedResponse[PlaceRead])
async def read_places(
    session: Annotated[AsyncSession, Depends(get_session)],
    search: str | None = None,
    scope: str | None = None,
    country: str | None = None,
    region: str | None = None,
    city: str | None = None,
    occurred_from: datetime | None = None,
    occurred_to: datetime | None = None,
    cursor: str | None = None,
    page: int = Query(default=1, ge=1, description="1-based page number"),
    page_size: int = Query(default=20, ge=1, le=200, description="Items per page"),
):
    return await list_typed_entities(
        session,
        EntityType.place,
        PlaceRead,
        search=search,
        scope=scope,
        country=country,
        region=region,
        city=city,
        occurred_from=occurred_from,
        occurred_to=occurred_to,
        page=page,
        page_size=page_size,
        cursor=cursor,
    )


@router.get("/{place_id}", response_model=PlaceRead)
async def read_place(
    place_id: uuid.UUID,
    session: Annotated[AsyncSession, Depends(get_session)],
    include_sources: Annotated[
        bool, Query(description="Include clickable provenance source links")
    ] = False,
):
    return await get_typed_entity_detail(
        session,
        EntityType.place,
        place_id,
        PlaceRead,
        "Place",
        include_sources=include_sources,
    )


@router.get(
    "/{place_id}/connections",
    response_model=PaginatedResponse[WeightedConnectionRead],
)
async def read_place_connections(
    place_id: uuid.UUID,
    session: Annotated[AsyncSession, Depends(get_session)],
    entity_type: EntityType | None = None,
    include_sources: bool = False,
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=20, ge=1, le=100),
):
    """Return SQL-paginated linked entities for a place."""
    return await list_entity_connections_paginated(
        session,
        EntityType.place,
        place_id,
        "Place",
        counterpart_type=entity_type,
        include_sources=include_sources,
        page=page,
        page_size=page_size,
    )


@router.put("/{place_id}", response_model=PlaceRead)
async def update_place(
    place_id: uuid.UUID,
    place_data: PlaceCreate,
    session: Annotated[AsyncSession, Depends(get_session)],
    _actor: Annotated[User | None, Depends(require_moderator_or_admin)],
):
    return await update_typed_entity(
        session, EntityType.place, place_id, place_data, "Place"
    )


@router.delete("/{place_id}")
async def delete_place(
    place_id: uuid.UUID,
    session: Annotated[AsyncSession, Depends(get_session)],
    _actor: Annotated[User | None, Depends(require_moderator_or_admin)],
):
    return await delete_typed_entity(session, EntityType.place, place_id, "Place")
