import math
import uuid
from typing import Annotated

from fastapi import APIRouter, Depends, Query
from sqlalchemy import and_, func
from sqlmodel import col, select
from sqlmodel.ext.asyncio.session import AsyncSession

from app.database import get_session
from app.models.pagination import PaginatedResponse
from app.models.source import SourceReference, SourceReferenceRead

router = APIRouter(prefix="/api", tags=["sources"])


@router.get("/sources", response_model=PaginatedResponse[SourceReferenceRead])
async def list_sources(
    session: Annotated[AsyncSession, Depends(get_session)],
    target_type: str | None = None,
    target_id: uuid.UUID | None = None,
    source_name: str | None = None,
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=20, ge=1, le=200),
):
    conditions = []
    if target_type is not None:
        conditions.append(col(SourceReference.target_type) == target_type)
    if target_id is not None:
        conditions.append(col(SourceReference.target_id) == target_id)
    if source_name is not None:
        conditions.append(col(SourceReference.source_name) == source_name)

    stmt_count = select(func.count()).select_from(SourceReference)
    stmt_rows = select(SourceReference)
    if conditions:
        clause = and_(*conditions)
        stmt_count = stmt_count.where(clause)
        stmt_rows = stmt_rows.where(clause)

    total = (await session.exec(stmt_count)).one()
    total_pages = max(1, math.ceil(total / page_size))

    rows = (
        await session.exec(
            stmt_rows.order_by(
                col(SourceReference.fetched_at).desc(), col(SourceReference.id)
            )
            .offset((page - 1) * page_size)
            .limit(page_size)
        )
    ).all()

    return PaginatedResponse(
        items=[SourceReferenceRead.model_validate(r) for r in rows],
        total=total,
        page=page,
        page_size=page_size,
        total_pages=total_pages,
    )


@router.get("/entities/{entity_id}/sources", response_model=list[SourceReferenceRead])
async def get_entity_sources(
    entity_id: uuid.UUID,
    session: Annotated[AsyncSession, Depends(get_session)],
    limit: int = Query(default=100, ge=1, le=500),
):
    stmt = (
        select(SourceReference)
        .where(
            (col(SourceReference.target_id) == entity_id)
            & (col(SourceReference.target_type) != "connection")
        )
        .order_by(col(SourceReference.source_name), col(SourceReference.url))
        .limit(limit)
    )
    rows = (await session.exec(stmt)).all()
    return [SourceReferenceRead.model_validate(r) for r in rows]


@router.get(
    "/connections/{connection_id}/sources", response_model=list[SourceReferenceRead]
)
async def get_connection_sources(
    connection_id: uuid.UUID,
    session: Annotated[AsyncSession, Depends(get_session)],
    limit: int = Query(default=100, ge=1, le=500),
):
    stmt = (
        select(SourceReference)
        .where(
            (col(SourceReference.target_id) == connection_id)
            & (col(SourceReference.target_type) == "connection")
        )
        .order_by(col(SourceReference.source_name), col(SourceReference.url))
        .limit(limit)
    )
    rows = (await session.exec(stmt)).all()
    return [SourceReferenceRead.model_validate(r) for r in rows]
