"""Admin, Observability, Media Credibility & Human-in-the-Loop (HITL) Moderation API."""

import os
import uuid
from datetime import UTC, datetime
from typing import Annotated, Any

from fastapi import APIRouter, Depends, HTTPException, Query
from pydantic import BaseModel
from sqlalchemy import and_, delete, func, or_
from sqlmodel import col, select
from sqlmodel.ext.asyncio.session import AsyncSession

from app.database import get_session
from app.models.connection import Connection
from app.models.entity import Entity, EntityType
from app.models.media import (
    MediaOutlet,
    MediaOutletUpsert,
    PoliticalLeaning,
    ReliabilityTier,
)
from app.models.resilience import EntityAlias
from app.models.source import SourceReference
from app.observability import log_pipeline_event
from app.services.cache import (
    connection_count_cache,
    entity_count_cache,
    invalidate_entity_caches,
)
from app.services.db_resilience import list_pipeline_runs, record_pipeline_run
from app.services.dedup_pipeline import _NON_PERSON_EXACT, is_junk_person_name
from app.services.media_registry import (
    apply_media_ratings_to_publications,
    extract_domain,
    seed_default_media_outlets,
)

router = APIRouter(prefix="/api/admin", tags=["admin"])

_HITL_TAXONOMY: list[dict[str, str]] = [
    {
        "stage": "Exact / High-Confidence Deduplication (>=0.92)",
        "mode": "automated",
        "reason": "Deterministic QID, Sejm ID, and high-overlap neighbor merges are safe without review.",
    },
    {
        "stage": "Ambiguous Deduplication & Homonyms (0.78–0.91)",
        "mode": "human_in_the_loop",
        "reason": "Similar names across regions/eras (e.g. father/son politicians or acronym orgs) need human confirmation to avoid wrongful merges.",
    },
    {
        "stage": "Media Outlet Political Leaning & Reliability Ratings",
        "mode": "human_in_the_loop",
        "reason": "Editorial line changes over time (e.g. public broadcasters after elections, newly emerging portals); moderators verify & override starter scores.",
    },
    {
        "stage": "Top-People Missing Biographies / Role Affiliations",
        "mode": "human_in_the_loop",
        "reason": "When Wikidata/Wikipedia lacks an English bio or newly appointed cabinet roles haven't synced yet, moderator curation prevents empty cards and preserves manual edits.",
    },
    {
        "stage": "Golden-Link Verification & Edge Disambiguation",
        "mode": "human_in_the_loop",
        "reason": "Verifying obvious political facts (PM -> party, NATO SG -> NATO) and deciding whether an ambiguous NER mention is a person vs place/book title.",
    },
    {
        "stage": "Link Freshness Decay, Weighting & Publication Promotion",
        "mode": "automated",
        "reason": "Purely mathematical exponential decay + reliability/corroboration multiplier executed on schedule.",
    },
]


class ModeratorEntityPatch(BaseModel):
    name: str | None = None
    description: str | None = None
    country_code: str | None = None
    country_name: str | None = None


@router.get("/overview")
async def get_admin_overview(
    session: Annotated[AsyncSession, Depends(get_session)],
) -> dict[str, Any]:
    """Single-request observability & data-quality overview for the Admin dashboard."""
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

    conn_rows = (
        await session.exec(
            select(col(Connection.label), func.count()).group_by(col(Connection.label))
        )
    ).all()
    connections_by_label = {
        str(getattr(lbl, "value", lbl)): int(cnt) for lbl, cnt in conn_rows
    }

    total_sources = int(
        (await session.exec(select(func.count()).select_from(SourceReference))).one()
    )
    total_aliases = int(
        (await session.exec(select(func.count()).select_from(EntityAlias))).one()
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

    recent_runs = await list_pipeline_runs(session, limit=20)
    quality_runs = await list_pipeline_runs(
        session, pipeline_name="quality_check", limit=5
    )
    latest_quality = quality_runs[0] if quality_runs else None

    return {
        "service": {
            "status": "healthy",
            "environment": os.getenv("CAATCH_ENV", "dev"),
            "build_tag": os.getenv("IMAGE_TAG", "local-dev"),
            "db_dialect": session.get_bind().dialect.name,
            "cache_entries": {
                "entity_count_cache": len(entity_count_cache),
                "connection_count_cache": len(connection_count_cache),
            },
        },
        "graph": {
            "total_entities": sum(entities_by_type.values()),
            "entities_by_type": entities_by_type,
            "total_connections": sum(connections_by_label.values()),
            "connections_by_label": connections_by_label,
            "total_sources": total_sources,
            "total_aliases": total_aliases,
            "total_media_outlets": total_outlets,
        },
        "media_distribution": {
            "total_publications": entities_by_type.get("publication", 0),
            "rated_publications": rated_pubs,
            "avg_reliability": round(rel_sum / rated_pubs, 3) if rated_pubs else 0.0,
            "by_leaning": media_by_leaning,
        },
        "latest_quality": latest_quality,
        "quality_history": quality_runs,
        "recent_runs": recent_runs,
        "observability_links": {
            "kibana_dashboard": os.getenv(
                "KIBANA_DASHBOARD_URL",
                "http://localhost:5601/app/dashboards#/view/caatch-observability-dev",
            ),
            "cockroach_ui": os.getenv("COCKROACH_UI_URL", "http://localhost:8080"),
            "api_docs": "/docs",
        },
    }


@router.get("/hitl-queue")
async def get_hitl_moderation_queue(
    session: Annotated[AsyncSession, Depends(get_session)],
    limit: int = Query(default=15, ge=1, le=50),
) -> dict[str, Any]:
    """Return concrete items requiring human moderator review across 4 HITL queues."""
    # 1. Top unclassified media publishers (publications where media_leaning IS NULL)
    unclassified_rows = (
        await session.exec(
            select(
                col(Entity.publisher),
                func.count().label("cnt"),
                func.max(col(Entity.url)),
            )
            .where(
                and_(
                    col(Entity.type) == EntityType.publication,
                    col(Entity.media_leaning).is_(None),
                    col(Entity.publisher).is_not(None),
                )
            )
            .group_by(col(Entity.publisher))
            .order_by(func.count().desc())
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

    # 2. Top-relevance people with missing or placeholder descriptions
    placeholder_or_missing = and_(
        col(Entity.type) == EntityType.person,
        or_(
            col(Entity.description).is_(None),
            func.length(func.trim(col(Entity.description))) < 20,
            col(Entity.description).like("Public figure mentioned in %"),
        ),
    )
    missing_bio_rows = (
        await session.exec(
            select(Entity)
            .where(placeholder_or_missing)
            .order_by(col(Entity.relevance_score).desc(), col(Entity.id).asc())
            .limit(limit)
        )
    ).all()
    missing_top_bios = [
        {
            "id": str(p.id),
            "name": p.name,
            "country_code": p.country_code,
            "description": p.description,
            "relevance_score": p.relevance_score,
            "connection_count": p.connection_count,
            "external_id": p.external_id,
        }
        for p in missing_bio_rows
    ]

    # 3. Suspicious NER person entries needing moderator purge/approval
    junk_cond = and_(
        col(Entity.type) == EntityType.person,
        or_(
            func.lower(col(Entity.name)).like("a %"),
            func.lower(col(Entity.name)).like("an %"),
            func.lower(col(Entity.name)).like("the %"),
            func.lower(func.trim(col(Entity.name))).in_(list(_NON_PERSON_EXACT)),
        ),
    )
    junk_rows = (
        await session.exec(
            select(Entity)
            .where(junk_cond)
            .order_by(col(Entity.relevance_score).desc(), col(Entity.id).asc())
            .limit(limit)
        )
    ).all()
    ner_junk_candidates = [
        {
            "id": str(p.id),
            "name": p.name,
            "external_id": p.external_id,
            "connection_count": p.connection_count,
            "reason": (
                "Known non-person place/org"
                if p.name.strip().lower() in _NON_PERSON_EXACT
                else (
                    "NER artifact (leading article / pattern)"
                    if is_junk_person_name(p.name, p.external_id)
                    else "Requires manual check"
                )
            ),
        }
        for p in junk_rows
    ]

    # 4. Latest quality check sample failures (golden links, etc.)
    q_runs = await list_pipeline_runs(session, pipeline_name="quality_check", limit=1)
    golden_gaps: list[str] = []
    if q_runs and isinstance(q_runs[0].get("summary"), dict):
        for chk in q_runs[0]["summary"].get("checks", []):
            if isinstance(chk, dict) and chk.get("name") == "golden_links":
                golden_gaps = list(chk.get("sample_failures", []))

    return {
        "taxonomy": _HITL_TAXONOMY,
        "queues": {
            "unclassified_media": unclassified_media,
            "missing_top_bios": missing_top_bios,
            "ner_junk_candidates": ner_junk_candidates,
            "golden_link_gaps": golden_gaps,
        },
    }


@router.get("/media-outlets")
async def list_media_outlets(
    session: Annotated[AsyncSession, Depends(get_session)],
    leaning: PoliticalLeaning | None = None,
    tier: ReliabilityTier | None = None,
    search: str | None = None,
) -> dict[str, Any]:
    """List rated media outlets with political leaning and factual reliability."""
    stmt = select(MediaOutlet)
    if leaning is not None:
        stmt = stmt.where(col(MediaOutlet.political_leaning) == leaning.value)
    if tier is not None:
        stmt = stmt.where(col(MediaOutlet.reliability_tier) == tier.value)
    if search:
        pattern = f"%{search}%"
        stmt = stmt.where(
            or_(
                col(MediaOutlet.domain).ilike(pattern),
                col(MediaOutlet.name).ilike(pattern),
            )
        )
    stmt = stmt.order_by(
        col(MediaOutlet.reliability_score).desc(), col(MediaOutlet.domain).asc()
    )
    rows = (await session.exec(stmt)).all()
    return {"items": [r.model_dump() for r in rows], "total": len(rows)}


@router.post("/media-outlets/seed")
async def seed_and_apply_media_outlets(
    session: Annotated[AsyncSession, Depends(get_session)],
) -> dict[str, Any]:
    """Seed starter media outlets (preserving moderator overrides) and tag publications."""

    async def _run() -> dict[str, Any]:
        seed_stats = await seed_default_media_outlets(session)
        apply_stats = await apply_media_ratings_to_publications(session)
        return {**seed_stats, **apply_stats}

    payload = await record_pipeline_run(session, "media_enrichment", _run)
    invalidate_entity_caches()
    log_pipeline_event("media_enrichment", stats=payload)
    return payload


@router.put("/media-outlets")
async def upsert_media_outlet(
    payload: MediaOutletUpsert,
    session: Annotated[AsyncSession, Depends(get_session)],
) -> dict[str, Any]:
    """Moderator create/update of a media outlet's leaning & reliability (human_verified=True)."""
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

    # Propagate updated rating to matching publications immediately
    apply_stats = await apply_media_ratings_to_publications(session)
    invalidate_entity_caches()
    return {"outlet": outlet.model_dump(), **apply_stats}


@router.patch("/entities/{entity_id}")
async def moderate_entity(
    entity_id: uuid.UUID,
    patch: ModeratorEntityPatch,
    session: Annotated[AsyncSession, Depends(get_session)],
) -> dict[str, Any]:
    """Moderator edit of an entity; locks `origin='manual'` so ingestion preserves it."""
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
    ent.origin = "manual"
    session.add(ent)
    await session.commit()
    await session.refresh(ent)
    invalidate_entity_caches()
    return {
        "id": str(ent.id),
        "name": ent.name,
        "description": ent.description,
        "country_code": ent.country_code,
        "origin": ent.origin,
    }


@router.delete("/entities/{entity_id}")
async def moderator_purge_entity(
    entity_id: uuid.UUID,
    session: Annotated[AsyncSession, Depends(get_session)],
) -> dict[str, str]:
    """Moderator delete of an NER junk entity with cascading edge/source cleanup."""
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
    invalidate_entity_caches()
    return {"status": "deleted", "id": str(entity_id)}
