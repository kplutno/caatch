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
    list_entity_connections_paginated,
    list_typed_entities,
    update_typed_entity,
)
from app.database import get_session
from app.models.entity import EntityType
from app.models.pagination import PaginatedResponse
from app.models.person import WeightedConnectionRead
from app.models.publication import PublicationCreate, PublicationRead
from app.models.user import User
from app.services.dirty_queue import enqueue_dirty_work
from app.services.security import require_moderator_or_admin

router = APIRouter(prefix="/api/publications", tags=["publications"])


@router.post("", response_model=PublicationRead)
async def create_publication(
    publication: PublicationCreate,
    session: Annotated[AsyncSession, Depends(get_session)],
    _actor: Annotated[User | None, Depends(require_moderator_or_admin)],
):
    created = await create_typed_entity(session, EntityType.publication, publication)
    # Decoupled nearline precompute: enqueue publication for offline ingestion worker
    # (embedding, ±72h event grouping, and projection refresh) with zero inline latency.
    await enqueue_dirty_work(
        session,
        reason="publication_created",
        entity_ids=[created.id],
        entity_type=EntityType.publication.value,
    )
    return created


@router.get("", response_model=PaginatedResponse[PublicationRead])
async def read_publications(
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
    ] = "freshness",
    include_sources: Annotated[
        bool, Query(description="Include clickable provenance source links")
    ] = False,
    cursor: str | None = None,
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=20, ge=1, le=200),
):
    return await list_typed_entities(
        session,
        EntityType.publication,
        PublicationRead,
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


@router.get("/{publication_id}", response_model=PublicationRead)
async def read_publication(
    publication_id: uuid.UUID,
    session: Annotated[AsyncSession, Depends(get_session)],
    include_sources: bool = False,
):
    return await get_typed_entity_detail(
        session,
        EntityType.publication,
        publication_id,
        PublicationRead,
        "Publication",
        include_sources=include_sources,
    )


@router.get(
    "/{publication_id}/mentions",
    response_model=PaginatedResponse[WeightedConnectionRead],
)
async def read_publication_mentions(
    publication_id: uuid.UUID,
    session: Annotated[AsyncSession, Depends(get_session)],
    entity_type: EntityType | None = None,
    include_sources: bool = False,
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=20, ge=1, le=100),
):
    return await list_entity_connections_paginated(
        session,
        EntityType.publication,
        publication_id,
        "Publication",
        counterpart_type=entity_type,
        include_sources=include_sources,
        page=page,
        page_size=page_size,
    )


@router.put("/{publication_id}", response_model=PublicationRead)
async def update_publication(
    publication_id: uuid.UUID,
    publication_data: PublicationCreate,
    session: Annotated[AsyncSession, Depends(get_session)],
    _actor: Annotated[User | None, Depends(require_moderator_or_admin)],
):
    return await update_typed_entity(
        session, EntityType.publication, publication_id, publication_data, "Publication"
    )


@router.delete("/{publication_id}")
async def delete_publication(
    publication_id: uuid.UUID,
    session: Annotated[AsyncSession, Depends(get_session)],
    _actor: Annotated[User | None, Depends(require_moderator_or_admin)],
):
    return await delete_typed_entity(
        session, EntityType.publication, publication_id, "Publication"
    )
