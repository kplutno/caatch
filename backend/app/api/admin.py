"""Admin & Moderator API: Data Quality, Media Filtering/Rating, Missing Bios & Duplicate Review.

Application/infrastructure observability lives in the ELK/Kibana stack; this API serves
non-technical data quality checks, media filtering & reliability ratings, fast missing-bio
moderation, and embedding-based duplicate people review & merge — strictly gated to `admin`
and `moderator` roles.
"""

import json
import math
import uuid
from datetime import UTC, datetime
from typing import Annotated, Any, Literal

from fastapi import APIRouter, Depends, HTTPException, Query, status
from pydantic import BaseModel
from sqlalchemy import and_, case, delete, func, or_
from sqlmodel import col, select
from sqlmodel.ext.asyncio.session import AsyncSession

from app.database import get_session
from app.models.connection import Connection
from app.models.duplicate_candidate import PersonDuplicateCandidate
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
from app.services.db_resilience import list_pipeline_runs
from app.services.dedup_pipeline import _NON_PERSON_EXACT, is_junk_person_name
from app.services.dirty_queue import enqueue_dirty_work
from app.services.duplicate_people import (
    dismiss_duplicate_candidate,
    merge_duplicate_people,
)
from app.services.media_registry import (
    extract_domain,
    propagate_single_outlet_to_publications,
)
from app.services.security import require_moderator_or_admin

router = APIRouter(prefix="/api/admin", tags=["admin"])

_LEANING_SCORE_DEFAULTS: dict[str, float] = {
    PoliticalLeaning.LEFT.value: -0.75,
    PoliticalLeaning.CENTER_LEFT.value: -0.35,
    PoliticalLeaning.CENTER.value: 0.0,
    PoliticalLeaning.CENTER_RIGHT.value: 0.35,
    PoliticalLeaning.RIGHT.value: 0.75,
    PoliticalLeaning.UNKNOWN.value: 0.0,
}

_RELIABILITY_SCORE_DEFAULTS: dict[str, float] = {
    ReliabilityTier.HIGH.value: 0.90,
    ReliabilityTier.MEDIUM.value: 0.72,
    ReliabilityTier.LOW.value: 0.40,
    ReliabilityTier.UNRATED.value: 0.50,
}


class ModeratorEntityPatch(BaseModel):
    name: str | None = None
    description: str | None = None
    country_code: str | None = None
    country_name: str | None = None
    is_journalist: bool | None = None
    media_leaning: str | None = None
    media_reliability: float | None = None


class MediaOutletQuickPatch(BaseModel):
    name: str | None = None
    country_code: str | None = None
    political_leaning: PoliticalLeaning | None = None
    leaning_score: float | None = None
    reliability_tier: ReliabilityTier | None = None
    reliability_score: float | None = None
    is_filtered_out: bool | None = None
    notes: str | None = None


class DuplicateMergeRequest(BaseModel):
    keep_id: uuid.UUID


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
                col(Entity.media_hidden),
                func.count(),
                func.avg(col(Entity.media_reliability)),
            )
            .where(col(Entity.type) == EntityType.publication)
            .group_by(col(Entity.media_leaning), col(Entity.media_hidden))
        )
    ).all()
    media_by_leaning: dict[str, int] = {}
    rated_pubs = 0
    visible_pubs = 0
    hidden_pubs = 0
    rel_sum = 0.0
    for leaning, is_hidden, cnt_raw, avg_rel in media_rows:
        cnt = int(cnt_raw)
        if is_hidden:
            hidden_pubs += cnt
        else:
            visible_pubs += cnt
        key = str(leaning) if leaning else "unclassified"
        media_by_leaning[key] = media_by_leaning.get(key, 0) + cnt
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
            "visible_publications": visible_pubs,
            "hidden_publications": hidden_pubs,
            "avg_reliability": round(rel_sum / rated_pubs, 3) if rated_pubs else 0.0,
            "by_leaning": media_by_leaning,
        },
        "latest_quality": latest_quality,
        "recent_runs": recent_runs,
    }
    return result


@router.get("/missing-bios")
async def list_people_missing_bios(
    session: Annotated[AsyncSession, Depends(get_session)],
    _actor: Annotated[User | None, Depends(require_moderator_or_admin)],
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=10, ge=1, le=50),
    include_total: bool = Query(
        default=False,
        description="Optional exact COUNT(*) (off by default so index-ordered paging stays <20ms)",
    ),
) -> dict[str, Any]:
    """Fast reverse-index paginated listing of non-journalist people needing biographies.

    Strictly sorted by `connection_count DESC, relevance_score DESC, id DESC` using
    `ix_entity_person_missing_bio_conn` so the most linked/cited people appear first
    without full-table scans.
    """
    missing_cond = and_(
        col(Entity.type) == EntityType.person,
        col(Entity.is_journalist) == False,
        or_(
            col(Entity.description).is_(None),
            func.length(func.trim(col(Entity.description))) < 20,
            col(Entity.description).like("Public figure mentioned in %"),
        ),
    )
    offset = (page - 1) * page_size
    rows = list(
        (
            await session.exec(
                select(Entity)
                .where(missing_cond)
                .order_by(
                    col(Entity.connection_count).desc(),
                    col(Entity.relevance_score).desc(),
                    col(Entity.id).desc(),
                )
                .offset(offset)
                .limit(page_size + 1)
            )
        ).all()
    )
    has_more = len(rows) > page_size
    sliced = rows[:page_size]

    total: int | None = None
    total_pages: int | None = None
    if include_total:
        total = int(
            (
                await session.exec(
                    select(func.count()).select_from(Entity).where(missing_cond)
                )
            ).one()
        )
        total_pages = max(1, math.ceil(total / page_size))

    return {
        "items": [
            {
                "id": str(p.id),
                "name": p.name,
                "country_code": p.country_code,
                "description": p.description,
                "connection_count": p.connection_count,
                "relevance_score": round(float(p.relevance_score), 2),
            }
            for p in sliced
        ],
        "page": page,
        "page_size": page_size,
        "has_more": has_more,
        "total": total,
        "total_pages": total_pages,
    }


@router.get("/duplicate-people")
async def list_duplicate_people_candidates(
    session: Annotated[AsyncSession, Depends(get_session)],
    _actor: Annotated[User | None, Depends(require_moderator_or_admin)],
    candidate_status: Annotated[
        Literal["pending", "merged", "dismissed", "all"],
        Query(alias="status"),
    ] = "pending",
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=8, ge=1, le=50),
) -> dict[str, Any]:
    """List embedding-discovered duplicate Person candidate pairs for human review."""
    conds = []
    if candidate_status != "all":
        conds.append(col(PersonDuplicateCandidate.status) == candidate_status)

    stmt_count = select(func.count()).select_from(PersonDuplicateCandidate)
    stmt_rows = select(PersonDuplicateCandidate)
    if conds:
        clause = and_(*conds)
        stmt_count = stmt_count.where(clause)
        stmt_rows = stmt_rows.where(clause)

    total = int((await session.exec(stmt_count)).one())
    total_pages = max(1, math.ceil(total / page_size))
    candidates = list(
        (
            await session.exec(
                stmt_rows.order_by(
                    col(PersonDuplicateCandidate.similarity_score).desc(),
                    col(PersonDuplicateCandidate.id).asc(),
                )
                .offset((page - 1) * page_size)
                .limit(page_size)
            )
        ).all()
    )

    person_ids: set[uuid.UUID] = set()
    for c in candidates:
        person_ids.add(c.person_a_id)
        person_ids.add(c.person_b_id)

    people_by_id: dict[uuid.UUID, Entity] = {}
    if person_ids:
        for ent in (
            await session.exec(
                select(Entity).where(col(Entity.id).in_(list(person_ids)))
            )
        ).all():
            people_by_id[ent.id] = ent

    def _serialize_person(ent: Entity | None, pid: uuid.UUID) -> dict[str, Any]:
        if ent is None:
            return {"id": str(pid), "name": "(removed)", "missing": True}
        return {
            "id": str(ent.id),
            "name": ent.name,
            "description": ent.description,
            "country_code": ent.country_code,
            "external_id": ent.external_id,
            "connection_count": ent.connection_count,
            "relevance_score": round(float(ent.relevance_score), 2),
        }

    items: list[dict[str, Any]] = []
    for c in candidates:
        reasons: list[str] = []
        if c.match_reasons_json:
            try:
                parsed = json.loads(c.match_reasons_json)
                if isinstance(parsed, list):
                    reasons = [str(x) for x in parsed]
            except ValueError:
                reasons = []
        items.append(
            {
                "id": str(c.id),
                "status": c.status,
                "similarity_score": round(float(c.similarity_score), 4),
                "description_similarity": round(float(c.description_similarity), 4),
                "name_similarity": round(float(c.name_similarity), 4),
                "shared_neighbors": int(c.shared_neighbors),
                "reasons": reasons,
                "person_a": _serialize_person(
                    people_by_id.get(c.person_a_id), c.person_a_id
                ),
                "person_b": _serialize_person(
                    people_by_id.get(c.person_b_id), c.person_b_id
                ),
                "reviewed_by_email": c.reviewed_by_email,
                "reviewed_at": c.reviewed_at.isoformat() if c.reviewed_at else None,
                "created_at": c.created_at.isoformat(),
            }
        )

    return {
        "items": items,
        "total": total,
        "page": page,
        "page_size": page_size,
        "total_pages": total_pages,
    }


@router.post("/duplicate-people/{candidate_id}/merge")
async def approve_duplicate_person_merge(
    candidate_id: uuid.UUID,
    payload: DuplicateMergeRequest,
    session: Annotated[AsyncSession, Depends(get_session)],
    actor: Annotated[User | None, Depends(require_moderator_or_admin)],
) -> dict[str, Any]:
    """Merge a reviewed duplicate Person pair into the chosen surviving `keep_id`."""
    cand = await session.get(PersonDuplicateCandidate, candidate_id)
    if cand is None:
        raise HTTPException(status_code=404, detail="Duplicate candidate not found")
    if cand.status != "pending":
        raise HTTPException(
            status_code=409,
            detail=f"Candidate already resolved ({cand.status})",
        )
    if payload.keep_id == cand.person_a_id:
        remove_id = cand.person_b_id
    elif payload.keep_id == cand.person_b_id:
        remove_id = cand.person_a_id
    else:
        raise HTTPException(
            status_code=400,
            detail="keep_id must match either person_a or person_b in the candidate pair",
        )

    try:
        return await merge_duplicate_people(
            session,
            keep_id=payload.keep_id,
            remove_id=remove_id,
            candidate_id=cand.id,
            reviewer_email=str(actor.email) if actor else "internal@caatch.local",
        )
    except LookupError as err:
        raise HTTPException(status_code=404, detail=str(err)) from err
    except ValueError as err:
        raise HTTPException(status_code=400, detail=str(err)) from err


@router.post("/duplicate-people/{candidate_id}/dismiss")
async def dismiss_duplicate_person_candidate(
    candidate_id: uuid.UUID,
    session: Annotated[AsyncSession, Depends(get_session)],
    actor: Annotated[User | None, Depends(require_moderator_or_admin)],
) -> dict[str, Any]:
    """Mark a duplicate Person candidate pair as not duplicates."""
    try:
        return await dismiss_duplicate_candidate(
            session,
            candidate_id=candidate_id,
            reviewer_email=str(actor.email) if actor else "internal@caatch.local",
        )
    except LookupError as err:
        raise HTTPException(status_code=404, detail=str(err)) from err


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
        col(Entity.is_journalist) == False,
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
            .order_by(
                col(Entity.connection_count).desc(),
                col(Entity.relevance_score).desc(),
                col(Entity.id).desc(),
            )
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
    visibility: Literal["all", "unrated", "visible", "filtered"] = "all",
    leaning: PoliticalLeaning | None = None,
    tier: ReliabilityTier | None = None,
    search: Annotated[str | None, Query(max_length=120)] = None,
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=15, ge=1, le=200),
) -> dict[str, Any]:
    """List SQL-paginated media outlets (rated, unrated, and filtered-out) with visibility counts."""
    counts_row = (
        await session.exec(
            select(
                func.count(),
                func.count(
                    case(
                        (
                            col(MediaOutlet.reliability_tier)
                            == ReliabilityTier.UNRATED.value,
                            1,
                        )
                    )
                ),
                func.count(
                    case(
                        (
                            and_(
                                col(MediaOutlet.is_filtered_out) == False,
                                col(MediaOutlet.reliability_tier)
                                != ReliabilityTier.UNRATED.value,
                            ),
                            1,
                        )
                    )
                ),
                func.count(
                    case(
                        (
                            or_(
                                col(MediaOutlet.is_filtered_out) == True,
                                col(MediaOutlet.reliability_tier)
                                == ReliabilityTier.UNRATED.value,
                            ),
                            1,
                        )
                    )
                ),
            ).select_from(MediaOutlet)
        )
    ).one()

    conditions = []
    if visibility == "unrated":
        conditions.append(
            col(MediaOutlet.reliability_tier) == ReliabilityTier.UNRATED.value
        )
    elif visibility == "visible":
        conditions.append(
            and_(
                col(MediaOutlet.is_filtered_out) == False,
                col(MediaOutlet.reliability_tier) != ReliabilityTier.UNRATED.value,
            )
        )
    elif visibility == "filtered":
        conditions.append(
            or_(
                col(MediaOutlet.is_filtered_out) == True,
                col(MediaOutlet.reliability_tier) == ReliabilityTier.UNRATED.value,
            )
        )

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
                col(MediaOutlet.publication_count).desc(),
                col(MediaOutlet.reliability_score).desc(),
                col(MediaOutlet.domain).asc(),
            )
            .offset((page - 1) * page_size)
            .limit(page_size)
        )
    ).all()
    return {
        "items": [r.model_dump() for r in rows],
        "counts": {
            "all": int(counts_row[0] or 0),
            "unrated": int(counts_row[1] or 0),
            "visible": int(counts_row[2] or 0),
            "filtered": int(counts_row[3] or 0),
        },
        "total": total,
        "page": page,
        "page_size": page_size,
        "total_pages": total_pages,
    }


@router.put("/media-outlets")
async def upsert_media_outlet(
    payload: MediaOutletUpsert,
    session: Annotated[AsyncSession, Depends(get_session)],
    _actor: Annotated[User | None, Depends(require_moderator_or_admin)],
) -> dict[str, Any]:
    """Moderator/admin create/update of a media outlet's leaning, reliability & UI filter status."""
    domain = extract_domain(payload.domain) or payload.domain.strip().lower()
    if not domain:
        raise HTTPException(status_code=400, detail="Valid media domain is required")

    now = datetime.now(UTC).replace(tzinfo=None)
    tier_val = str(getattr(payload.reliability_tier, "value", payload.reliability_tier))
    eff_filtered = (
        True if tier_val == ReliabilityTier.UNRATED.value else payload.is_filtered_out
    )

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
            is_filtered_out=eff_filtered,
            publication_count=payload.publication_count,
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
        outlet.is_filtered_out = eff_filtered
        outlet.human_verified = True
        outlet.notes = payload.notes
        outlet.updated_at = now

    session.add(outlet)
    await session.commit()
    await session.refresh(outlet)

    updated_pubs = await propagate_single_outlet_to_publications(session, outlet)
    await enqueue_dirty_work(session, reason="media_outlet_updated")
    return {
        "outlet": outlet.model_dump(),
        "publications_updated": updated_pubs,
        "queued_for_precompute": True,
    }


@router.patch("/media-outlets/{domain:path}")
async def patch_media_outlet(
    domain: str,
    patch: MediaOutletQuickPatch,
    session: Annotated[AsyncSession, Depends(get_session)],
    _actor: Annotated[User | None, Depends(require_moderator_or_admin)],
) -> dict[str, Any]:
    """Quick 1-click inline rating & visibility toggle for a media outlet."""
    clean_domain = extract_domain(domain) or domain.strip().lower()
    if not clean_domain:
        raise HTTPException(status_code=400, detail="Valid media domain is required")

    outlet = await session.get(MediaOutlet, clean_domain)
    if outlet is None:
        raise HTTPException(status_code=404, detail="Media outlet not found")

    prev_tier = str(getattr(outlet.reliability_tier, "value", outlet.reliability_tier))

    if patch.name is not None and patch.name.strip():
        outlet.name = patch.name.strip()
    if patch.country_code is not None:
        outlet.country_code = patch.country_code.strip().upper() or None
    if patch.political_leaning is not None:
        leaning_val = str(
            getattr(patch.political_leaning, "value", patch.political_leaning)
        )
        outlet.political_leaning = patch.political_leaning
        outlet.leaning_score = (
            patch.leaning_score
            if patch.leaning_score is not None
            else _LEANING_SCORE_DEFAULTS.get(leaning_val, 0.0)
        )
    elif patch.leaning_score is not None:
        outlet.leaning_score = patch.leaning_score

    if patch.reliability_tier is not None:
        next_tier = str(
            getattr(patch.reliability_tier, "value", patch.reliability_tier)
        )
        outlet.reliability_tier = patch.reliability_tier
        outlet.reliability_score = (
            max(0.0, min(1.0, float(patch.reliability_score)))
            if patch.reliability_score is not None
            else _RELIABILITY_SCORE_DEFAULTS.get(next_tier, 0.5)
        )
        if next_tier == ReliabilityTier.UNRATED.value:
            outlet.is_filtered_out = True
        elif (
            prev_tier == ReliabilityTier.UNRATED.value and patch.is_filtered_out is None
        ):
            # Rating an unrated source automatically shows it in UI unless explicitly filtered out
            outlet.is_filtered_out = False
    elif patch.reliability_score is not None:
        outlet.reliability_score = max(0.0, min(1.0, float(patch.reliability_score)))

    if patch.is_filtered_out is not None:
        cur_tier = str(
            getattr(outlet.reliability_tier, "value", outlet.reliability_tier)
        )
        if not patch.is_filtered_out and cur_tier == ReliabilityTier.UNRATED.value:
            # Un-filtering an unrated outlet promotes it to Medium reliability by default
            outlet.reliability_tier = ReliabilityTier.MEDIUM
            outlet.reliability_score = _RELIABILITY_SCORE_DEFAULTS[
                ReliabilityTier.MEDIUM.value
            ]
        outlet.is_filtered_out = patch.is_filtered_out

    if patch.notes is not None:
        outlet.notes = patch.notes.strip() or None

    outlet.human_verified = True
    outlet.updated_at = datetime.now(UTC).replace(tzinfo=None)
    session.add(outlet)
    await session.commit()
    await session.refresh(outlet)

    updated_pubs = await propagate_single_outlet_to_publications(session, outlet)
    await enqueue_dirty_work(session, reason="media_outlet_updated")
    return {
        "outlet": outlet.model_dump(),
        "publications_updated": updated_pubs,
        "queued_for_precompute": True,
    }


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
    """Moderator/admin removal of an invalid entity with indexed edge/source cleanup."""
    ent = await session.get(Entity, entity_id)
    if ent is None:
        raise HTTPException(status_code=404, detail="Entity not found")
    # Two separate indexed deletes (never OR across source_id/target_id on CockroachDB)
    await session.exec(delete(Connection).where(col(Connection.source_id) == entity_id))
    await session.exec(delete(Connection).where(col(Connection.target_id) == entity_id))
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
