"""Admin & Moderator API: Data Quality, Media Reliability/Leaning & HITL Review Queues.

Application/infrastructure observability lives in the ELK/Kibana stack; this API serves
ONLY non-technical data quality checks, media outlet ratings, and human-in-the-loop
moderation queues — strictly gated to `admin` and `moderator` roles.
"""

import math
import uuid
from datetime import UTC, datetime
from typing import Annotated, Any

from fastapi import APIRouter, Depends, HTTPException, Query, status
from pydantic import BaseModel
from sqlalchemy import and_, delete, func, or_
from sqlmodel import col, select
from sqlmodel.ext.asyncio.session import AsyncSession

from app.database import get_session
from app.models.connection import Connection
from app.models.entity import Entity, EntityType
from app.models.feedback import (
    EditorialFeedback,
    EditorialFeedbackCreate,
    EditorialFeedbackRead,
    EditorialFeedbackUpdate,
    FeedbackStatus,
)
from app.models.media import (
    MediaOutlet,
    MediaOutletUpsert,
    PoliticalLeaning,
    ReliabilityTier,
)
from app.models.pagination import PaginatedResponse
from app.models.source import SourceReference
from app.models.user import User
from app.observability import log_pipeline_event
from app.services.db_resilience import list_pipeline_runs, record_pipeline_run
from app.services.dedup_pipeline import _NON_PERSON_EXACT, is_junk_person_name
from app.services.dirty_queue import enqueue_dirty_work
from app.services.media_registry import (
    apply_media_ratings_to_publications,
    extract_domain,
    seed_default_media_outlets,
)
from app.services.security import require_admin, require_moderator_or_admin

router = APIRouter(prefix="/api/admin", tags=["admin"])


class ModeratorEntityPatch(BaseModel):
    name: str | None = None
    description: str | None = None
    country_code: str | None = None
    country_name: str | None = None
    is_journalist: bool | None = None
    media_leaning: str | None = None
    media_reliability: float | None = None


@router.get("/overview")
async def get_admin_overview(
    session: Annotated[AsyncSession, Depends(get_session)],
    _actor: Annotated[User | None, Depends(require_moderator_or_admin)],
) -> dict[str, Any]:
    """Return data-quality summary, content counts, media spectrum, and recent runs."""
    entity_rows = (
        await session.exec(
            select(col(Entity.type), func.count()).group_by(col(Entity.type))
        )
    ).all()
    entities_by_type: dict[str, int] = {
        "person": 0,
        "event": 0,
        "organization": 0,
        "place": 0,
        "publication": 0,
    }
    for etype, cnt in entity_rows:
        entities_by_type[str(getattr(etype, "value", etype))] = int(cnt)

    total_connections = int(
        (await session.exec(select(func.count()).select_from(Connection))).one()
    )
    total_outlets = int(
        (await session.exec(select(func.count()).select_from(MediaOutlet))).one()
    )

    media_rows = (
        await session.exec(
            select(
                col(Entity.media_leaning),
                func.count(),
                func.avg(col(Entity.media_reliability)),
            )
            .where(col(Entity.type) == EntityType.publication)
            .group_by(col(Entity.media_leaning))
        )
    ).all()
    media_by_leaning: dict[str, int] = {}
    rated_pubs = 0
    rel_sum = 0.0
    for leaning, cnt_raw, avg_rel in media_rows:
        cnt = int(cnt_raw)
        key = str(leaning) if leaning else "unclassified"
        media_by_leaning[key] = cnt
        if leaning is not None and leaning != "unknown":
            rated_pubs += cnt
            if avg_rel is not None:
                rel_sum += float(avg_rel) * cnt

    recent_runs = await list_pipeline_runs(session, limit=12)
    quality_runs = await list_pipeline_runs(
        session, pipeline_name="quality_check", limit=5
    )
    latest_quality = quality_runs[0] if quality_runs else None

    result = {
        "graph": {
            "total_entities": sum(entities_by_type.values()),
            "entities_by_type": entities_by_type,
            "total_connections": total_connections,
            "total_media_outlets": total_outlets,
        },
        "media_distribution": {
            "total_publications": entities_by_type.get("publication", 0),
            "rated_publications": rated_pubs,
            "avg_reliability": round(rel_sum / rated_pubs, 3) if rated_pubs else 0.0,
            "by_leaning": media_by_leaning,
        },
        "latest_quality": latest_quality,
        "recent_runs": recent_runs,
    }
    return result


@router.get("/hitl-queue")
async def get_hitl_moderation_queue(
    session: Annotated[AsyncSession, Depends(get_session)],
    _actor: Annotated[User | None, Depends(require_moderator_or_admin)],
    limit: int = Query(default=10, ge=1, le=50),
    unclassified_page: int = Query(default=1, ge=1),
    missing_bios_page: int = Query(default=1, ge=1),
    junk_page: int = Query(default=1, ge=1),
) -> dict[str, Any]:
    """Return SQL-paginated concrete items needing human review."""
    unclassified_cond = and_(
        col(Entity.type) == EntityType.publication,
        col(Entity.media_leaning).is_(None),
        col(Entity.publisher).is_not(None),
    )
    unclassified_total = int(
        (
            await session.exec(
                select(func.count(func.distinct(col(Entity.publisher)))).where(
                    unclassified_cond
                )
            )
        ).one()
    )
    unclassified_rows = (
        await session.exec(
            select(
                col(Entity.publisher),
                func.count().label("cnt"),
                func.max(col(Entity.url)),
            )
            .where(unclassified_cond)
            .group_by(col(Entity.publisher))
            .order_by(func.count().desc(), col(Entity.publisher).asc())
            .offset((unclassified_page - 1) * limit)
            .limit(limit)
        )
    ).all()
    unclassified_media = [
        {
            "publisher": str(pub),
            "suggested_domain": extract_domain(str(sample_url))
            or str(pub).lower().strip(),
            "publication_count": int(cnt),
            "sample_url": str(sample_url) if sample_url else None,
        }
        for pub, cnt, sample_url in unclassified_rows
    ]

    placeholder_or_missing = and_(
        col(Entity.type) == EntityType.person,
        or_(
            col(Entity.description).is_(None),
            func.length(func.trim(col(Entity.description))) < 20,
            col(Entity.description).like("Public figure mentioned in %"),
        ),
    )
    missing_bio_total = int(
        (
            await session.exec(
                select(func.count()).select_from(Entity).where(placeholder_or_missing)
            )
        ).one()
    )
    missing_bio_rows = (
        await session.exec(
            select(Entity)
            .where(placeholder_or_missing)
            .order_by(col(Entity.relevance_score).desc(), col(Entity.id).asc())
            .offset((missing_bios_page - 1) * limit)
            .limit(limit)
        )
    ).all()
    missing_top_bios = [
        {
            "id": str(p.id),
            "name": p.name,
            "country_code": p.country_code,
            "description": p.description,
            "connection_count": p.connection_count,
        }
        for p in missing_bio_rows
    ]

    junk_cond = and_(
        col(Entity.type) == EntityType.person,
        or_(
            func.lower(col(Entity.name)).like("a %"),
            func.lower(col(Entity.name)).like("an %"),
            func.lower(col(Entity.name)).like("the %"),
            func.lower(func.trim(col(Entity.name))).in_(list(_NON_PERSON_EXACT)),
        ),
    )
    junk_total = int(
        (
            await session.exec(
                select(func.count()).select_from(Entity).where(junk_cond)
            )
        ).one()
    )
    junk_rows = (
        await session.exec(
            select(Entity)
            .where(junk_cond)
            .order_by(col(Entity.relevance_score).desc(), col(Entity.id).asc())
            .offset((junk_page - 1) * limit)
            .limit(limit)
        )
    ).all()
    ner_junk_candidates = [
        {
            "id": str(p.id),
            "name": p.name,
            "connection_count": p.connection_count,
            "reason": (
                "Place or organization listed as a person"
                if p.name.strip().lower() in _NON_PERSON_EXACT
                else (
                    "Likely article headline fragment"
                    if is_junk_person_name(p.name, p.external_id)
                    else "Needs manual check"
                )
            ),
        }
        for p in junk_rows
    ]

    q_runs = await list_pipeline_runs(session, pipeline_name="quality_check", limit=1)
    golden_gaps: list[str] = []
    if q_runs and isinstance(q_runs[0].get("summary"), dict):
        for chk in q_runs[0]["summary"].get("checks", []):
            if isinstance(chk, dict) and chk.get("name") == "golden_links":
                golden_gaps = list(chk.get("sample_failures", []))

    payload = {
        "queues": {
            "unclassified_media": unclassified_media,
            "missing_top_bios": missing_top_bios,
            "ner_junk_candidates": ner_junk_candidates,
            "golden_link_gaps": golden_gaps,
        },
        "pagination": {
            "unclassified_media": {
                "total": unclassified_total,
                "page": unclassified_page,
                "page_size": limit,
                "total_pages": max(1, math.ceil(unclassified_total / limit)),
            },
            "missing_top_bios": {
                "total": missing_bio_total,
                "page": missing_bios_page,
                "page_size": limit,
                "total_pages": max(1, math.ceil(missing_bio_total / limit)),
            },
            "ner_junk_candidates": {
                "total": junk_total,
                "page": junk_page,
                "page_size": limit,
                "total_pages": max(1, math.ceil(junk_total / limit)),
            },
        },
    }
    return payload


@router.get("/media-outlets")
async def list_media_outlets(
    session: Annotated[AsyncSession, Depends(get_session)],
    _actor: Annotated[User | None, Depends(require_moderator_or_admin)],
    leaning: PoliticalLeaning | None = None,
    tier: ReliabilityTier | None = None,
    search: Annotated[str | None, Query(max_length=120)] = None,
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=15, ge=1, le=200),
) -> dict[str, Any]:
    """List SQL-paginated rated media outlets with political leaning and factual reliability."""
    conditions = []
    if leaning is not None:
        conditions.append(col(MediaOutlet.political_leaning) == leaning.value)
    if tier is not None:
        conditions.append(col(MediaOutlet.reliability_tier) == tier.value)
    if search and search.strip():
        pattern = f"%{search.strip()}%"
        conditions.append(
            or_(
                col(MediaOutlet.domain).ilike(pattern),
                col(MediaOutlet.name).ilike(pattern),
            )
        )

    stmt_count = select(func.count()).select_from(MediaOutlet)
    stmt_rows = select(MediaOutlet)
    if conditions:
        clause = and_(*conditions)
        stmt_count = stmt_count.where(clause)
        stmt_rows = stmt_rows.where(clause)

    total = int((await session.exec(stmt_count)).one())
    total_pages = max(1, math.ceil(total / page_size))
    rows = (
        await session.exec(
            stmt_rows.order_by(
                col(MediaOutlet.reliability_score).desc(),
                col(MediaOutlet.domain).asc(),
            )
            .offset((page - 1) * page_size)
            .limit(page_size)
        )
    ).all()
    return {
        "items": [r.model_dump() for r in rows],
        "total": total,
        "page": page,
        "page_size": page_size,
        "total_pages": total_pages,
    }


@router.post("/media-outlets/seed")
async def seed_and_apply_media_outlets(
    session: Annotated[AsyncSession, Depends(get_session)],
    _admin: Annotated[User | None, Depends(require_admin)],
) -> dict[str, Any]:
    """Admin-only: seed starter media outlets (preserving verified edits) and tag publications."""

    async def _run() -> dict[str, Any]:
        seed_stats = await seed_default_media_outlets(session)
        apply_stats = await apply_media_ratings_to_publications(session)
        return {**seed_stats, **apply_stats}

    payload = await record_pipeline_run(session, "media_enrichment", _run)
    log_pipeline_event("media_enrichment", stats=payload)
    return payload


@router.put("/media-outlets")
async def upsert_media_outlet(
    payload: MediaOutletUpsert,
    session: Annotated[AsyncSession, Depends(get_session)],
    _actor: Annotated[User | None, Depends(require_moderator_or_admin)],
) -> dict[str, Any]:
    """Moderator/admin create/update of a media outlet's leaning & reliability."""
    domain = extract_domain(payload.domain) or payload.domain.strip().lower()
    if not domain:
        raise HTTPException(status_code=400, detail="Valid media domain is required")

    now = datetime.now(UTC).replace(tzinfo=None)
    existing = await session.get(MediaOutlet, domain)
    if existing is None:
        outlet = MediaOutlet(
            domain=domain,
            name=payload.name.strip() or domain,
            aliases_csv=payload.aliases_csv,
            country_code=payload.country_code.upper() if payload.country_code else None,
            political_leaning=payload.political_leaning,
            leaning_score=payload.leaning_score,
            reliability_tier=payload.reliability_tier,
            reliability_score=payload.reliability_score,
            is_state_media=payload.is_state_media,
            human_verified=True,
            notes=payload.notes,
            updated_at=now,
        )
    else:
        outlet = existing
        outlet.name = payload.name.strip() or outlet.name
        outlet.aliases_csv = payload.aliases_csv
        outlet.country_code = (
            payload.country_code.upper() if payload.country_code else None
        )
        outlet.political_leaning = payload.political_leaning
        outlet.leaning_score = payload.leaning_score
        outlet.reliability_tier = payload.reliability_tier
        outlet.reliability_score = payload.reliability_score
        outlet.is_state_media = payload.is_state_media
        outlet.human_verified = True
        outlet.notes = payload.notes
        outlet.updated_at = now

    session.add(outlet)
    await session.commit()
    await session.refresh(outlet)

    # Offload bulk 56k-publication media rating propagation to ingestion precompute worker
    await enqueue_dirty_work(session, reason="media_outlet_updated")
    return {"outlet": outlet.model_dump(), "queued_for_precompute": True}


@router.patch("/entities/{entity_id}")
async def moderate_entity(
    entity_id: uuid.UUID,
    patch: ModeratorEntityPatch,
    session: Annotated[AsyncSession, Depends(get_session)],
    _actor: Annotated[User | None, Depends(require_moderator_or_admin)],
) -> dict[str, Any]:
    """Moderator/admin edit of an entity; locks `origin='manual'` so ingestion preserves it."""
    ent = await session.get(Entity, entity_id)
    if ent is None:
        raise HTTPException(status_code=404, detail="Entity not found")
    if patch.name is not None and patch.name.strip():
        ent.name = patch.name.strip()
    if patch.description is not None:
        ent.description = patch.description.strip() or None
    if patch.country_code is not None:
        ent.country_code = patch.country_code.strip().upper() or None
    if patch.country_name is not None:
        ent.country_name = patch.country_name.strip() or None
    if patch.is_journalist is not None:
        ent.is_journalist = patch.is_journalist
    if patch.media_leaning is not None:
        ent.media_leaning = patch.media_leaning.strip() or None
    if patch.media_reliability is not None:
        ent.media_reliability = max(0.0, min(1.0, float(patch.media_reliability)))
    ent.origin = "manual"
    session.add(ent)
    await session.commit()
    await session.refresh(ent)
    await enqueue_dirty_work(
        session,
        reason="entity_updated",
        entity_ids=[ent.id],
        entity_type=str(getattr(ent.type, "value", ent.type)),
    )
    return {
        "id": str(ent.id),
        "name": ent.name,
        "description": ent.description,
        "country_code": ent.country_code,
        "is_journalist": ent.is_journalist,
        "media_leaning": ent.media_leaning,
        "media_reliability": ent.media_reliability,
        "origin": ent.origin,
    }


@router.delete("/entities/{entity_id}")
async def moderator_purge_entity(
    entity_id: uuid.UUID,
    session: Annotated[AsyncSession, Depends(get_session)],
    _actor: Annotated[User | None, Depends(require_moderator_or_admin)],
) -> dict[str, str]:
    """Moderator/admin removal of an invalid entity with cascading edge/source cleanup."""
    ent = await session.get(Entity, entity_id)
    if ent is None:
        raise HTTPException(status_code=404, detail="Entity not found")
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
    await session.delete(ent)
    await session.commit()
    return {"status": "deleted", "id": str(entity_id)}


@router.get("/feedback", response_model=PaginatedResponse[EditorialFeedbackRead])
async def list_editorial_feedback(
    session: Annotated[AsyncSession, Depends(get_session)],
    _actor: Annotated[User | None, Depends(require_moderator_or_admin)],
    feedback_status: Annotated[
        FeedbackStatus | None, Query(alias="status", description="open or resolved")
    ] = None,
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=15, ge=1, le=100),
) -> PaginatedResponse[EditorialFeedbackRead]:
    """List human editorial feedback entries submitted by admins and moderators."""
    stmt_count = select(func.count()).select_from(EditorialFeedback)
    stmt_rows = select(EditorialFeedback)
    if feedback_status is not None:
        cond = col(EditorialFeedback.status) == feedback_status.value
        stmt_count = stmt_count.where(cond)
        stmt_rows = stmt_rows.where(cond)

    total = int((await session.exec(stmt_count)).one())
    total_pages = max(1, math.ceil(total / page_size))
    rows = (
        await session.exec(
            stmt_rows.order_by(
                col(EditorialFeedback.created_at).desc(),
                col(EditorialFeedback.id).desc(),
            )
            .offset((page - 1) * page_size)
            .limit(page_size)
        )
    ).all()
    return PaginatedResponse(
        items=[EditorialFeedbackRead.model_validate(r) for r in rows],
        total=total,
        page=page,
        page_size=page_size,
        total_pages=total_pages,
    )


@router.post(
    "/feedback",
    response_model=EditorialFeedbackRead,
    status_code=status.HTTP_201_CREATED,
)
async def create_editorial_feedback(
    payload: EditorialFeedbackCreate,
    session: Annotated[AsyncSession, Depends(get_session)],
    actor: Annotated[User | None, Depends(require_moderator_or_admin)],
) -> EditorialFeedbackRead:
    """Submit a human editorial feedback note (available to admins and moderators)."""
    clean_msg = payload.message.strip()
    if len(clean_msg) < 3:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="Feedback message must be at least 3 characters.",
        )
    clean_target = (payload.target_name or "").strip() or None
    entry = EditorialFeedback(
        category=payload.category,
        target_name=clean_target,
        target_entity_id=payload.target_entity_id,
        message=clean_msg,
        status=FeedbackStatus.OPEN,
        author_id=actor.id if actor else None,
        author_email=str(actor.email) if actor else "internal@caatch.local",
        author_role=(
            str(getattr(actor.role, "value", actor.role)) if actor else "admin"
        ),
    )
    session.add(entry)
    await session.commit()
    await session.refresh(entry)
    return EditorialFeedbackRead.model_validate(entry)


@router.patch("/feedback/{feedback_id}", response_model=EditorialFeedbackRead)
async def update_editorial_feedback_status(
    feedback_id: uuid.UUID,
    payload: EditorialFeedbackUpdate,
    session: Annotated[AsyncSession, Depends(get_session)],
    actor: Annotated[User | None, Depends(require_moderator_or_admin)],
) -> EditorialFeedbackRead:
    """Mark an editorial feedback item as resolved or reopen it (admins & moderators)."""
    entry = await session.get(EditorialFeedback, feedback_id)
    if entry is None:
        raise HTTPException(status_code=404, detail="Feedback item not found")
    entry.status = payload.status
    if payload.status == FeedbackStatus.RESOLVED:
        entry.resolved_at = datetime.now(UTC).replace(tzinfo=None)
        entry.resolved_by_email = str(actor.email) if actor else "internal@caatch.local"
    else:
        entry.resolved_at = None
        entry.resolved_by_email = None
    session.add(entry)
    await session.commit()
    await session.refresh(entry)
    return EditorialFeedbackRead.model_validate(entry)
