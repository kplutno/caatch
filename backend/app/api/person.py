import uuid
from datetime import date, datetime
from typing import Annotated

from fastapi import APIRouter, Depends, Query
from sqlmodel.ext.asyncio.session import AsyncSession

from app.api._entity_crud import (
    PersonEventSort,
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
from app.models.person import (
    PersonCreate,
    PersonRead,
    PersonTimelineResponse,
    TimelineGranularity,
    WeightedConnectionRead,
)
from app.models.similarity import SimilarPersonRead
from app.models.user import User
from app.services.security import require_moderator_or_admin
from app.services.similar_read import get_similar_people
from app.services.timeline_read import get_person_historical_timeline

router = APIRouter(prefix="/api/persons", tags=["persons"])


@router.post("", response_model=PersonRead)
async def create_person(
    person: PersonCreate,
    session: Annotated[AsyncSession, Depends(get_session)],
    _actor: Annotated[User, Depends(require_moderator_or_admin)],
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
    is_fictional: Annotated[
        bool | None,
        Query(description="Optional filter for fictional characters (true/false)"),
    ] = None,
    is_journalist: Annotated[
        bool | None,
        Query(
            description="Filter journalists (default false: journalists are excluded from the main people feed)"
        ),
    ] = False,
    sort: Annotated[
        SortOrder, Query(description="Sort order: 'name', 'freshness', or 'relevance'")
    ] = "name",
    include_sources: Annotated[
        bool, Query(description="Include clickable provenance source links")
    ] = False,
    source_name: Annotated[
        str | None,
        Query(
            description="Optional filter for inline sources (e.g. 'wikipedia' for fast feed loads)"
        ),
    ] = None,
    include_connections: Annotated[
        bool, Query(description="Include freshness-weighted attached connections")
    ] = False,
    include_breakdown: Annotated[
        bool,
        Query(
            description="Include per-entity-type connection breakdown counts (set false on simplified feeds for max speed)"
        ),
    ] = True,
    connection_entity_type: Annotated[
        EntityType | None,
        Query(description="Optional filter for preview connections (e.g. 'event')"),
    ] = None,
    dynamic_connections: Annotated[
        bool,
        Query(
            description="Dynamically size preview connections by freshness (up to max_connections_per_entity)"
        ),
    ] = False,
    max_connections_per_entity: int = Query(default=10, ge=1, le=20),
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
        is_fictional=is_fictional,
        is_journalist=is_journalist,
        sort=sort,
        include_sources=include_sources,
        source_name=source_name,
        include_connections=include_connections,
        include_breakdown=include_breakdown,
        connection_entity_type=connection_entity_type,
        dynamic_connections=dynamic_connections,
        max_connections_per_entity=max_connections_per_entity,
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


@router.get(
    "/{person_id}/connections",
    response_model=PaginatedResponse[WeightedConnectionRead],
)
async def read_person_connections(
    person_id: uuid.UUID,
    session: Annotated[AsyncSession, Depends(get_session)],
    entity_type: Annotated[
        EntityType | None,
        Query(description="Optional filter by linked entity type"),
    ] = None,
    include_sources: Annotated[
        bool, Query(description="Include clickable provenance source links")
    ] = False,
    sort: Annotated[
        PersonEventSort,
        Query(
            description="Event sort order when entity_type='event': 'smart' (default), 'recent', or 'impact'"
        ),
    ] = "smart",
    major_only: Annotated[
        bool,
        Query(
            description="When entity_type='event', return top-level storylines and big events only"
        ),
    ] = False,
    storylines_only: Annotated[
        bool,
        Query(
            description="When entity_type='event', return artificial Storyline entities only (is_parent_event=true)"
        ),
    ] = False,
    lang: Annotated[
        str | None,
        Query(
            max_length=12,
            description="Optional ISO-639-1 language code for localized Storyline titles/descriptions",
        ),
    ] = None,
    page: int = Query(default=1, ge=1, description="1-based page number"),
    page_size: int = Query(default=15, ge=1, le=100, description="Items per page"),
):
    return await list_entity_connections_paginated(
        session,
        EntityType.person,
        person_id,
        "Person",
        counterpart_type=entity_type,
        include_sources=include_sources,
        event_sort=sort if entity_type == EntityType.event else None,
        major_events_only=major_only and entity_type == EntityType.event,
        storylines_only=storylines_only and entity_type == EntityType.event,
        lang=lang,
        page=page,
        page_size=page_size,
    )


@router.get("/{person_id}/timeline", response_model=PersonTimelineResponse)
async def read_person_timeline(
    person_id: uuid.UUID,
    session: Annotated[AsyncSession, Depends(get_session)],
    granularity: Annotated[
        TimelineGranularity,
        Query(
            description="Timeline grouping granularity: 'daily', 'weekly', or 'monthly'"
        ),
    ] = "monthly",
    major_only: Annotated[
        bool,
        Query(description="Show only major/biggest events per period"),
    ] = True,
    max_per_bucket: int = Query(
        default=3,
        ge=1,
        le=10,
        description="Maximum biggest events returned per time period",
    ),
    before: Annotated[
        date | None,
        Query(
            description="ISO date cursor (YYYY-MM-DD) to load earlier periods on scroll"
        ),
    ] = None,
    limit: int = Query(
        default=12,
        ge=1,
        le=40,
        description="Number of timeline periods per scroll page",
    ),
    lang: Annotated[
        str | None,
        Query(
            max_length=12,
            description="Optional ISO-639-1 language code for localized Storyline fields",
        ),
    ] = None,
):
    """Return cursor-paginated chronological timeline buckets of a person's biggest events."""
    return await get_person_historical_timeline(
        session,
        person_id,
        granularity=granularity,
        major_only=major_only,
        max_per_bucket=max_per_bucket,
        before=before,
        limit=limit,
        lang=lang,
    )


@router.get("/{person_id}/similar", response_model=list[SimilarPersonRead])
async def read_similar_persons(
    person_id: uuid.UUID,
    session: Annotated[AsyncSession, Depends(get_session)],
    limit: int = Query(default=10, ge=1, le=50),
):
    """Return precomputed Top-K similar people with scores and shared context reasons."""
    return await get_similar_people(session, person_id, limit=limit)


@router.put("/{person_id}", response_model=PersonRead)
async def update_person(
    person_id: uuid.UUID,
    person_data: PersonCreate,
    session: Annotated[AsyncSession, Depends(get_session)],
    _actor: Annotated[User, Depends(require_moderator_or_admin)],
):
    return await update_typed_entity(
        session, EntityType.person, person_id, person_data, "Person"
    )


@router.delete("/{person_id}")
async def delete_person(
    person_id: uuid.UUID,
    session: Annotated[AsyncSession, Depends(get_session)],
    _actor: Annotated[User, Depends(require_moderator_or_admin)],
):
    return await delete_typed_entity(session, EntityType.person, person_id, "Person")
