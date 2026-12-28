import uuid
from datetime import datetime
from typing import Annotated

from fastapi import APIRouter, Depends, Query
from sqlmodel.ext.asyncio.session import AsyncSession

from app.api._entity_crud import (
    create_typed_entity,
    delete_typed_entity,
    get_typed_entity,
    list_typed_entities,
    update_typed_entity,
)
from app.database import get_session
from app.models.entity import EntityType
from app.models.organization import OrganizationCreate, OrganizationRead
from app.models.pagination import PaginatedResponse

router = APIRouter(prefix="/api/organizations", tags=["organizations"])


@router.post("", response_model=OrganizationRead)
async def create_organization(
    organization: OrganizationCreate,
    session: Annotated[AsyncSession, Depends(get_session)],
):
    return await create_typed_entity(session, EntityType.organization, organization)


@router.get("", response_model=PaginatedResponse[OrganizationRead])
async def read_organizations(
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
        EntityType.organization,
        OrganizationRead,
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


@router.get("/{organization_id}", response_model=OrganizationRead)
async def read_organization(
    organization_id: uuid.UUID, session: Annotated[AsyncSession, Depends(get_session)]
):
    return await get_typed_entity(
        session, EntityType.organization, organization_id, "Organization"
    )


@router.put("/{organization_id}", response_model=OrganizationRead)
async def update_organization(
    organization_id: uuid.UUID,
    organization_data: OrganizationCreate,
    session: Annotated[AsyncSession, Depends(get_session)],
):
    return await update_typed_entity(
        session,
        EntityType.organization,
        organization_id,
        organization_data,
        "Organization",
    )


@router.delete("/{organization_id}")
async def delete_organization(
    organization_id: uuid.UUID, session: Annotated[AsyncSession, Depends(get_session)]
):
    return await delete_typed_entity(
        session, EntityType.organization, organization_id, "Organization"
    )
