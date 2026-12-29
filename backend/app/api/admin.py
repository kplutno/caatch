"""Admin & Moderator API: Data Health, Media Filtering/Rating, Missing Bios, Duplicate Review & Config.

All expensive graph aggregations are precomputed offline into `admin_overview_projection`
by `caatch-pipelines` so `/api/admin/overview` serves in <15ms (instead of full-table
COUNT(*) scans across 234k entities & 500k connections).
"""

import json
import math
import uuid
from datetime import UTC, datetime
from typing import Annotated, Any, Literal

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel
from sqlalchemy import and_, case, delete, func, or_
from sqlmodel import col, select
from sqlmodel.ext.asyncio.session import AsyncSession

from app.database import get_session
from app.models.connection import Connection
from app.models.duplicate_candidate import PersonDuplicateCandidate
from app.models.entity import Entity, EntityType
from app.models.media import (
    MediaOutlet,
    MediaOutletUpsert,
    PoliticalLeaning,
    ReliabilityTier,
)
from app.models.projections import AdminOverviewProjection
from app.models.reference import GeoScopeUpsert, WeightPolicyUpsert
from app.models.source import SourceReference
from app.models.user import User
from app.observability import log_admin_event
from app.services.db_resilience import list_pipeline_runs
from app.services.dirty_queue import enqueue_dirty_work
from app.services.duplicate_people import (
    dismiss_duplicate_candidate,
    merge_duplicate_people,
)
from app.services.reference_store import (
    extract_domain,
    list_geo_scopes_from_db,
    list_weight_policies_from_db,
    upsert_geo_scope_in_db,
    upsert_weight_policy_in_db,
)
from app.services.security import require_moderator_or_admin, user_role_name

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
    is_visible: bool | None = None
    is_filtered_out: bool | None = None
    notes: str | None = None


def _media_visibility_reason(outlet: MediaOutlet) -> str:
    """Return a concise, human-readable explanation of why this outlet is visible or filtered out."""
    tier = str(getattr(outlet.reliability_tier, "value", outlet.reliability_tier))
    if outlet.is_visible:
        if outlet.human_verified:
            if tier == ReliabilityTier.UNRATED.value:
                return "Visible: manually enabled by a moderator (reliability not yet rated)."
            return f"Visible: rated {tier} reliability and approved by a moderator."
        return f"Visible: curated {tier}-reliability source shown in the public UI."
    if tier == ReliabilityTier.UNRATED.value and not outlet.human_verified:
        return "Filtered out: unrated source (hidden by default until enabled or rated). Articles are still ingested and weighted."
    if outlet.human_verified:
        return "Filtered out: manually hidden by a moderator. Articles are still ingested, weighted, and stored."
    return "Filtered out: excluded from public UI display (articles remain stored and weighted)."


def _serialize_media_outlet(outlet: MediaOutlet) -> dict[str, Any]:
    data = outlet.model_dump()
    data["is_visible"] = bool(outlet.is_visible)
    data["is_filtered_out"] = not bool(outlet.is_visible)
    data["visibility_reason"] = _media_visibility_reason(outlet)
    return data


class DuplicateMergeRequest(BaseModel):
    keep_id: uuid.UUID


async def _compute_live_overview_fallback(
    session: AsyncSession,
) -> tuple[dict[str, Any], dict[str, Any]]:
    """Fallback aggregate read used only when `admin_overview_projection` has not been seeded yet."""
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

    graph = {
        "total_entities": sum(entities_by_type.values()),
        "entities_by_type": entities_by_type,
        "total_connections": total_connections,
        "total_media_outlets": total_outlets,
    }
    media_distribution = {
        "total_publications": entities_by_type.get("publication", 0),
        "rated_publications": rated_pubs,
        "visible_publications": visible_pubs,
        "hidden_publications": hidden_pubs,
        "avg_reliability": round(rel_sum / rated_pubs, 3) if rated_pubs else 0.0,
        "by_leaning": media_by_leaning,
    }
    return graph, media_distribution


@router.get("/overview")
async def get_admin_overview(
    session: Annotated[AsyncSession, Depends(get_session)],
    _actor: Annotated[User, Depends(require_moderator_or_admin)],
) -> dict[str, Any]:
    """Return data-quality summary, content counts, media spectrum, and recent runs.

    Reads the 1-row batch-precomputed `admin_overview_projection` PK (<3ms) so this route
    never contends on full-table `COUNT(*)` scans across live CockroachDB writes.
    """
    proj = await session.get(AdminOverviewProjection, 1)
    graph: dict[str, Any] | None = None
    media_distribution: dict[str, Any] | None = None
    projection_updated_at: str | None = None

    if proj is not None:
        try:
            parsed_graph = json.loads(proj.graph_json or "{}")
            parsed_media = json.loads(proj.media_distribution_json or "{}")
            if (
                isinstance(parsed_graph, dict)
                and parsed_graph
                and isinstance(parsed_media, dict)
            ):
                graph = parsed_graph
                media_distribution = parsed_media
                projection_updated_at = proj.updated_at.isoformat()
        except ValueError:
            graph = None
            media_distribution = None

    if graph is None or media_distribution is None:
        graph, media_distribution = await _compute_live_overview_fallback(session)

    recent_runs = await list_pipeline_runs(session, limit=12)
    quality_runs = await list_pipeline_runs(
        session, pipeline_name="quality_check", limit=1
    )
    latest_quality = quality_runs[0] if quality_runs else None

    return {
        "graph": graph,
        "media_distribution": media_distribution,
        "latest_quality": latest_quality,
        "recent_runs": recent_runs,
        "projection_updated_at": projection_updated_at,
    }


@router.get("/missing-bios")
async def list_people_missing_bios(
    session: Annotated[AsyncSession, Depends(get_session)],
    _actor: Annotated[User, Depends(require_moderator_or_admin)],
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=10, ge=1, le=50),
    include_total: bool = Query(
        default=False,
        description="Optional exact COUNT(*) (off by default so index-ordered paging stays <20ms)",
    ),
) -> dict[str, Any]:
    """Fast reverse-index paginated listing of non-journalist people needing biographies."""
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
    _actor: Annotated[User, Depends(require_moderator_or_admin)],
    candidate_status: Annotated[
        Literal["pending", "merged", "dismissed", "all"],
        Query(alias="status"),
    ] = "pending",
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=8, ge=1, le=50),
) -> dict[str, Any]:
    """List SQL-paginated embedding-discovered duplicate Person candidate pairs for review."""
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
    actor: Annotated[User, Depends(require_moderator_or_admin)],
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
        res = await merge_duplicate_people(
            session,
            keep_id=payload.keep_id,
            remove_id=remove_id,
            candidate_id=cand.id,
            reviewer_email=actor.email,
        )
    except LookupError as err:
        raise HTTPException(status_code=404, detail=str(err)) from err
    except ValueError as err:
        raise HTTPException(status_code=400, detail=str(err)) from err

    log_admin_event(
        "duplicate_people_merged",
        actor_email=actor.email,
        actor_role=user_role_name(actor),
        target=str(payload.keep_id),
        details={"candidate_id": str(candidate_id), "removed_id": str(remove_id)},
    )
    return res


@router.post("/duplicate-people/{candidate_id}/dismiss")
async def dismiss_duplicate_person_candidate(
    candidate_id: uuid.UUID,
    session: Annotated[AsyncSession, Depends(get_session)],
    actor: Annotated[User, Depends(require_moderator_or_admin)],
) -> dict[str, Any]:
    """Mark a duplicate Person candidate pair as not duplicates."""
    try:
        res = await dismiss_duplicate_candidate(
            session,
            candidate_id=candidate_id,
            reviewer_email=actor.email,
        )
    except LookupError as err:
        raise HTTPException(status_code=404, detail=str(err)) from err

    log_admin_event(
        "duplicate_people_dismissed",
        actor_email=actor.email,
        actor_role=user_role_name(actor),
        target=str(candidate_id),
    )
    return res


@router.get("/media-outlets")
async def list_media_outlets(
    session: Annotated[AsyncSession, Depends(get_session)],
    _actor: Annotated[User, Depends(require_moderator_or_admin)],
    visibility: Literal["all", "visible", "filtered", "unrated"] = "all",
    leaning: PoliticalLeaning | None = None,
    tier: ReliabilityTier | None = None,
    search: Annotated[str | None, Query(max_length=120)] = None,
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=15, ge=1, le=200),
) -> dict[str, Any]:
    """List SQL-paginated media outlets using indexed `is_visible` filtering and clear visibility reasons."""
    counts_row = (
        await session.exec(
            select(
                func.count(),
                func.count(case((col(MediaOutlet.is_visible) == True, 1))),
                func.count(case((col(MediaOutlet.is_visible) == False, 1))),
                func.count(
                    case(
                        (
                            col(MediaOutlet.reliability_tier)
                            == ReliabilityTier.UNRATED.value,
                            1,
                        )
                    )
                ),
            ).select_from(MediaOutlet)
        )
    ).one()

    conditions = []
    if visibility == "visible":
        conditions.append(col(MediaOutlet.is_visible) == True)
    elif visibility == "filtered":
        conditions.append(col(MediaOutlet.is_visible) == False)
    elif visibility == "unrated":
        conditions.append(
            col(MediaOutlet.reliability_tier) == ReliabilityTier.UNRATED.value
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
        "items": [_serialize_media_outlet(r) for r in rows],
        "counts": {
            "all": int(counts_row[0] or 0),
            "visible": int(counts_row[1] or 0),
            "filtered": int(counts_row[2] or 0),
            "unrated": int(counts_row[3] or 0),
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
    actor: Annotated[User, Depends(require_moderator_or_admin)],
) -> dict[str, Any]:
    """Moderator/admin create/update of a media outlet's leaning, reliability & explicit visibility."""
    domain = extract_domain(payload.domain) or payload.domain.strip().lower()
    if not domain:
        raise HTTPException(status_code=400, detail="Valid media domain is required")

    now = datetime.now(UTC).replace(tzinfo=None)
    tier_val = str(getattr(payload.reliability_tier, "value", payload.reliability_tier))
    if payload.is_visible is not None:
        eff_visible = bool(payload.is_visible)
    elif payload.is_filtered_out:
        eff_visible = False
    else:
        eff_visible = tier_val != ReliabilityTier.UNRATED.value
    eff_filtered = not eff_visible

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
            is_visible=eff_visible,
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
        outlet.is_visible = eff_visible
        outlet.is_filtered_out = eff_filtered
        outlet.human_verified = True
        outlet.notes = payload.notes
        outlet.updated_at = now

    session.add(outlet)
    await session.commit()
    await session.refresh(outlet)

    await enqueue_dirty_work(session, reason="media_outlet_updated")
    log_admin_event(
        "media_outlet_upserted",
        actor_email=actor.email,
        actor_role=user_role_name(actor),
        target=domain,
        details={"tier": tier_val, "is_visible": eff_visible},
    )
    return {
        "outlet": _serialize_media_outlet(outlet),
        "queued_for_precompute": True,
    }


@router.patch("/media-outlets/{domain:path}")
async def patch_media_outlet(
    domain: str,
    patch: MediaOutletQuickPatch,
    session: Annotated[AsyncSession, Depends(get_session)],
    actor: Annotated[User, Depends(require_moderator_or_admin)],
) -> dict[str, Any]:
    """Quick 1-click inline rating & bidirectional visibility toggle (`is_visible` is authoritative)."""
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

    explicit_visibility: bool | None = None
    if patch.is_visible is not None:
        explicit_visibility = bool(patch.is_visible)
    elif patch.is_filtered_out is not None:
        explicit_visibility = not bool(patch.is_filtered_out)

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
        if explicit_visibility is None:
            if next_tier == ReliabilityTier.UNRATED.value:
                outlet.is_visible = False
                outlet.is_filtered_out = True
            elif prev_tier == ReliabilityTier.UNRATED.value:
                outlet.is_visible = True
                outlet.is_filtered_out = False
    elif patch.reliability_score is not None:
        outlet.reliability_score = max(0.0, min(1.0, float(patch.reliability_score)))

    # Explicit visibility toggle ALWAYS wins cleanly in both directions (true=visible, false=hidden)
    if explicit_visibility is not None:
        outlet.is_visible = explicit_visibility
        outlet.is_filtered_out = not explicit_visibility

    if patch.notes is not None:
        outlet.notes = patch.notes.strip() or None

    outlet.human_verified = True
    outlet.updated_at = datetime.now(UTC).replace(tzinfo=None)
    session.add(outlet)
    await session.commit()
    await session.refresh(outlet)

    await enqueue_dirty_work(session, reason="media_outlet_updated")
    log_admin_event(
        "media_outlet_patched",
        actor_email=actor.email,
        actor_role=user_role_name(actor),
        target=clean_domain,
        details={
            "tier": str(
                getattr(outlet.reliability_tier, "value", outlet.reliability_tier)
            ),
            "is_visible": outlet.is_visible,
        },
    )
    return {
        "outlet": _serialize_media_outlet(outlet),
        "queued_for_precompute": True,
    }


@router.get("/geo-scopes")
async def list_geo_scopes(
    session: Annotated[AsyncSession, Depends(get_session)],
    _actor: Annotated[User, Depends(require_moderator_or_admin)],
) -> dict[str, Any]:
    """List DB-backed geopolitical scopes (seeded from `pipelines/data/geo_scopes.yaml`)."""
    return {"items": await list_geo_scopes_from_db(session)}


@router.put("/geo-scopes")
async def save_geo_scope(
    payload: GeoScopeUpsert,
    session: Annotated[AsyncSession, Depends(get_session)],
    actor: Annotated[User, Depends(require_moderator_or_admin)],
) -> dict[str, Any]:
    """Update or create a geopolitical scope directly in CockroachDB (`human_verified=True`)."""
    saved = await upsert_geo_scope_in_db(session, payload)
    await enqueue_dirty_work(session, reason="geo_scope_updated")
    log_admin_event(
        "geo_scope_updated",
        actor_email=actor.email,
        actor_role=user_role_name(actor),
        target=saved["scope_key"],
        details={"country_count": len(saved["countries"])},
    )
    return {"scope": saved, "queued_for_precompute": True}


@router.get("/weight-policies")
async def list_admin_weight_policies(
    session: Annotated[AsyncSession, Depends(get_session)],
    _actor: Annotated[User, Depends(require_moderator_or_admin)],
) -> dict[str, Any]:
    """List DB-backed link weighting policies (seeded from `pipelines/data/weight_policies.yaml`)."""
    return {"items": await list_weight_policies_from_db(session)}


@router.put("/weight-policies")
async def save_weight_policy(
    payload: WeightPolicyUpsert,
    session: Annotated[AsyncSession, Depends(get_session)],
    actor: Annotated[User, Depends(require_moderator_or_admin)],
) -> dict[str, Any]:
    """Override a link weighting policy directly in CockroachDB (`human_verified=True`)."""
    saved = await upsert_weight_policy_in_db(session, payload)
    log_admin_event(
        "weight_policy_updated",
        actor_email=actor.email,
        actor_role=user_role_name(actor),
        target=saved["policy_key"],
        details={"base_weight": saved["base_weight"]},
    )
    return {"policy": saved}


@router.patch("/entities/{entity_id}")
async def moderate_entity(
    entity_id: uuid.UUID,
    patch: ModeratorEntityPatch,
    session: Annotated[AsyncSession, Depends(get_session)],
    actor: Annotated[User, Depends(require_moderator_or_admin)],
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
    log_admin_event(
        "entity_moderated",
        actor_email=actor.email,
        actor_role=user_role_name(actor),
        target=str(ent.id),
        details={"name": ent.name},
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
    actor: Annotated[User, Depends(require_moderator_or_admin)],
) -> dict[str, str]:
    """Moderator/admin removal of an invalid entity with indexed edge/source cleanup."""
    ent = await session.get(Entity, entity_id)
    if ent is None:
        raise HTTPException(status_code=404, detail="Entity not found")
    ent_name = ent.name
    # Two separate indexed deletes (never OR across source_id/target_id on CockroachDB)
    await session.exec(delete(Connection).where(col(Connection.source_id) == entity_id))
    await session.exec(delete(Connection).where(col(Connection.target_id) == entity_id))
    await session.exec(
        delete(SourceReference).where(col(SourceReference.target_id) == entity_id)
    )
    await session.delete(ent)
    await session.commit()
    log_admin_event(
        "entity_purged",
        actor_email=actor.email,
        actor_role=user_role_name(actor),
        target=str(entity_id),
        details={"name": ent_name},
    )
    return {"status": "deleted", "id": str(entity_id)}
