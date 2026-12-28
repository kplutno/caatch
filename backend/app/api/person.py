import uuid
from datetime import datetime
from typing import Annotated

from fastapi import APIRouter, Depends, Query
from sqlmodel.ext.asyncio.session import AsyncSession

from app.api._entity_crud import (
    SortOrder,
    create_typed_entity,
    delete_typed_entity,
    get_typed_entity_detail,
    list_typed_entities,
    update_typed_entity,
)
from app.database import get_session
from app.models.entity import EntityType
from app.models.pagination import PaginatedResponse
from app.models.person import PersonCreate, PersonRead

router = APIRouter(prefix="/api/persons", tags=["persons"])


@router.post("", response_model=PersonRead)
async def create_person(
    person: PersonCreate, session: Annotated[AsyncSession, Depends(get_session)]
):
    return await create_typed_entity(session, EntityType.person, person)


@router.get("", response_model=PaginatedResponse[PersonRead])
async def read_persons(
    session: Annotated[AsyncSession, Depends(get_session)],
    search: str | None = None,
    scope: str | None = None,
    country: str | None = None,
    region: str | None = None,
    city: str | None = None,
    occurred_from: datetime | None = None,
    occurred_to: datetime | None = None,
    sort: Annotated[
        SortOrder, Query(description="Sort order: 'name', 'freshness', or 'relevance'")
    ] = "name",
    include_sources: Annotated[
        bool, Query(description="Include clickable provenance source links")
    ] = False,
    include_connections: Annotated[
        bool, Query(description="Include freshness-weighted attached connections")
    ] = False,
    cursor: str | None = None,
    page: int = Query(default=1, ge=1, description="1-based page number"),
    page_size: int = Query(default=20, ge=1, le=200, description="Items per page"),
):
    return await list_typed_entities(
        session,
        EntityType.person,
        PersonRead,
        search=search,
        scope=scope,
        country=country,
        region=region,
        city=city,
        occurred_from=occurred_from,
        occurred_to=occurred_to,
        sort=sort,
        include_sources=include_sources,
        include_connections=include_connections,
        page=page,
        page_size=page_size,
        cursor=cursor,
    )


@router.get("/{person_id}", response_model=PersonRead)
async def read_person(
    person_id: uuid.UUID,
    session: Annotated[AsyncSession, Depends(get_session)],
    include_sources: Annotated[
        bool, Query(description="Include clickable provenance source links")
    ] = False,
    include_connections: Annotated[
        bool, Query(description="Include freshness-weighted attached connections")
    ] = False,
    max_connections: int = Query(default=100, ge=1, le=500),
):
    return await get_typed_entity_detail(
        session,
        EntityType.person,
        person_id,
        PersonRead,
        "Person",
        include_sources=include_sources,
        include_connections=include_connections,
        max_connections=max_connections,
    )


@router.put("/{person_id}", response_model=PersonRead)
async def update_person(
    person_id: uuid.UUID,
    person_data: PersonCreate,
    session: Annotated[AsyncSession, Depends(get_session)],
):
    return await update_typed_entity(
        session, EntityType.person, person_id, person_data, "Person"
    )


@router.delete("/{person_id}")
async def delete_person(
    person_id: uuid.UUID, session: Annotated[AsyncSession, Depends(get_session)]
):
    return await delete_typed_entity(session, EntityType.person, person_id, "Person")
