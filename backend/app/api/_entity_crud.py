"""Shared SQL-native CRUD, pagination, cursor, and time-filter helpers for Entity."""

import base64
import json
import math
import uuid
from datetime import datetime
from typing import Any, Literal, TypeVar

from fastapi import HTTPException
from sqlalchemy import and_, delete, func, or_, tuple_, union_all
from sqlalchemy import select as sa_select
from sqlmodel import col, select
from sqlmodel.ext.asyncio.session import AsyncSession

from app.models.connection import Connection, ConnectionLabel
from app.models.entity import Entity, EntityBase, EntityType
from app.models.pagination import PaginatedResponse
from app.models.person import WeightedConnectionRead
from app.models.source import SourceReference, SourceReferenceRead
from app.services.cache import (
    connection_count_cache,
    entity_count_cache,
    invalidate_entity_caches,
)
from app.services.db_resilience import run_with_db_retry
from app.services.freshness import (
    evaluate_connection_freshness,
    recompute_entity_scores,
)
from app.services.geo_scopes import resolve_country_codes

SortOrder = Literal["name", "freshness", "relevance"]

TRead = TypeVar("TRead", bound=EntityBase)


def encode_cursor(name: str, entity_id: uuid.UUID) -> str:
    payload = json.dumps({"n": name, "i": str(entity_id)}).encode("utf-8")
    return base64.urlsafe_b64encode(payload).decode("ascii")


def decode_cursor(cursor: str) -> tuple[str, uuid.UUID]:
    try:
        raw = base64.urlsafe_b64decode(cursor.encode("ascii"))
        data = json.loads(raw.decode("utf-8"))
        return str(data["n"]), uuid.UUID(data["i"])
    except Exception as err:
        raise HTTPException(
            status_code=400, detail="Invalid pagination cursor"
        ) from err


async def create_typed_entity(
    session: AsyncSession,
    entity_type: EntityType,
    data: EntityBase,
) -> Entity:
    db_obj = Entity(
        type=entity_type,
        name=data.name,
        description=data.description,
        url=data.url,
        publisher=data.publisher,
        country_code=data.country_code.upper() if data.country_code else None,
        country_name=data.country_name,
        region=data.region,
        city=data.city,
        latitude=data.latitude,
        longitude=data.longitude,
        place_kind=data.place_kind,
        occurred_at=data.occurred_at,
        ended_at=data.ended_at,
        published_at=data.published_at,
        source_updated_at=data.source_updated_at,
        external_id=data.external_id,
        origin="manual",
    )
    session.add(db_obj)
    await session.commit()
    await session.refresh(db_obj)
    invalidate_entity_caches()
    return db_obj


async def list_typed_entities(
    session: AsyncSession,
    entity_type: EntityType,
    read_cls: type[TRead],
    *,
    search: str | None = None,
    scope: str | None = None,
    country: str | None = None,
    region: str | None = None,
    city: str | None = None,
    occurred_from: datetime | None = None,
    occurred_to: datetime | None = None,
    sort: SortOrder = "name",
    include_sources: bool = False,
    source_name: str | None = None,
    include_connections: bool = False,
    include_breakdown: bool = True,
    connection_entity_type: EntityType | None = None,
    dynamic_connections: bool = False,
    max_connections_per_entity: int = 10,
    page: int = 1,
    page_size: int = 20,
    cursor: str | None = None,
) -> PaginatedResponse[TRead]:
    """SQL-native filtered listing supporting geo scopes, name, freshness, and relevance."""
    return await run_with_db_retry(
        session,
        lambda: _list_typed_entities_once(
            session,
            entity_type,
            read_cls,
            search=search,
            scope=scope,
            country=country,
            region=region,
            city=city,
            occurred_from=occurred_from,
            occurred_to=occurred_to,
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
        ),
        max_attempts=3,
        base_delay_seconds=0.05,
    )


async def _list_typed_entities_once(
    session: AsyncSession,
    entity_type: EntityType,
    read_cls: type[TRead],
    *,
    search: str | None = None,
    scope: str | None = None,
    country: str | None = None,
    region: str | None = None,
    city: str | None = None,
    occurred_from: datetime | None = None,
    occurred_to: datetime | None = None,
    sort: SortOrder = "name",
    include_sources: bool = False,
    source_name: str | None = None,
    include_connections: bool = False,
    include_breakdown: bool = True,
    connection_entity_type: EntityType | None = None,
    dynamic_connections: bool = False,
    max_connections_per_entity: int = 10,
    page: int = 1,
    page_size: int = 20,
    cursor: str | None = None,
) -> PaginatedResponse[TRead]:
    conditions = [col(Entity.type) == entity_type]
    if search:
        conditions.append(col(Entity.name).ilike(f"%{search}%"))
    country_codes = resolve_country_codes(scope=scope, country=country)
    if country_codes is not None:
        conditions.append(col(Entity.country_code).in_(country_codes))
    if region:
        conditions.append(col(Entity.region).ilike(f"%{region}%"))
    if city:
        conditions.append(col(Entity.city).ilike(f"%{city}%"))
    if occurred_from is not None:
        conditions.append(col(Entity.occurred_at) >= occurred_from)
    if occurred_to is not None:
        conditions.append(col(Entity.occurred_at) <= occurred_to)

    base_filter = and_(*conditions)

    count_key = (
        f"ent_cnt:{entity_type.value}:{search or ''}:{scope or ''}:{country or ''}:"
        f"{region or ''}:{city or ''}:{occurred_from}:{occurred_to}"
    )
    cached_total = entity_count_cache.get(count_key)
    if cached_total is not None:
        total = int(cached_total)
    else:
        total = int(
            (
                await session.exec(
                    select(func.count()).select_from(Entity).where(base_filter)
                )
            ).one()
        )
        entity_count_cache.set(count_key, total)
    total_pages = max(1, math.ceil(total / page_size))

    stmt = select(Entity).where(base_filter)
    if cursor and sort == "name":
        after_name, after_id = decode_cursor(cursor)
        stmt = stmt.where(
            tuple_(col(Entity.name), col(Entity.id)) > (after_name, after_id)
        )
        stmt = stmt.order_by(col(Entity.name), col(Entity.id)).limit(page_size + 1)
        rows = list((await session.exec(stmt)).all())
        has_more = len(rows) > page_size
        sliced = rows[:page_size]
        next_cursor = (
            encode_cursor(sliced[-1].name, sliced[-1].id)
            if has_more and sliced
            else None
        )
    else:
        if sort == "freshness":
            stmt = stmt.order_by(
                func.coalesce(col(Entity.published_at), col(Entity.occurred_at))
                .desc()
                .nulls_last(),
                col(Entity.ingested_at).desc().nulls_last(),
                col(Entity.id).asc(),
            )
        elif sort == "relevance":
            # All-DESC ordering matches reverse index scan of ix_entity_type_score /
            # ix_entity_type_country_score_cc (30 index keys vs 134k full-table scan!)
            stmt = stmt.order_by(
                col(Entity.relevance_score).desc(),
                col(Entity.connection_count).desc(),
                col(Entity.id).desc(),
            )
        else:
            stmt = stmt.order_by(col(Entity.name).asc(), col(Entity.id).asc())

        stmt = stmt.offset((page - 1) * page_size).limit(page_size)
        sliced = list((await session.exec(stmt)).all())
        has_more = page * page_size < total
        next_cursor = (
            encode_cursor(sliced[-1].name, sliced[-1].id)
            if sort == "name" and has_more and sliced
            else None
        )

    sources_by_id: dict[uuid.UUID, list[SourceReferenceRead]] = {}
    if include_sources and sliced:
        entity_ids = [obj.id for obj in sliced]
        src_conds = [
            col(SourceReference.target_id).in_(entity_ids),
            col(SourceReference.target_type) == entity_type.value,
        ]
        if source_name:
            src_conds.append(col(SourceReference.source_name) == source_name.lower())
        src_stmt = (
            select(SourceReference)
            .where(and_(*src_conds))
            .order_by(col(SourceReference.source_name), col(SourceReference.url))
        )
        for src in (await session.exec(src_stmt)).all():
            sources_by_id.setdefault(src.target_id, []).append(
                SourceReferenceRead.model_validate(src)
            )

    breakdown_by_id: dict[uuid.UUID, dict[str, int]] = {}
    top_conns_by_id: dict[uuid.UUID, list[WeightedConnectionRead]] = {}
    if include_connections and sliced:
        page_ids = [obj.id for obj in sliced]
        page_map = {obj.id: obj for obj in sliced}

        # 1. Optional SQL GROUP BY connection_breakdown (skipped when UI doesn't display counts).
        # Uses index-only source_type/target_type from ix_conn_src_fast / ix_conn_dst_fast
        # when populated (eliminating 15,000+ Entity PK joins on top supernodes).
        if include_breakdown:
            bd_null_out = sa_select(col(Connection.id)).where(
                and_(
                    col(Connection.source_id).in_(page_ids),
                    col(Connection.target_type).is_(None),
                )
            )
            bd_null_in = sa_select(col(Connection.id)).where(
                and_(
                    col(Connection.target_id).in_(page_ids),
                    col(Connection.source_type).is_(None),
                )
            )
            bd_has_null = (
                await session.execute(union_all(bd_null_out, bd_null_in).limit(1))
            ).first()
            if bd_has_null is None:
                out_bd_fast: Any = sa_select(
                    col(Connection.source_id).label("anchor_id"),
                    col(Connection.target_type).label("cp_type"),
                ).where(col(Connection.source_id).in_(page_ids))
                in_bd_fast: Any = sa_select(
                    col(Connection.target_id).label("anchor_id"),
                    col(Connection.source_type).label("cp_type"),
                ).where(col(Connection.target_id).in_(page_ids))
                bd_fast_subq = union_all(out_bd_fast, in_bd_fast).subquery()
                bd_stmt = sa_select(
                    bd_fast_subq.c.anchor_id,
                    bd_fast_subq.c.cp_type,
                    func.count().label("cnt"),
                ).group_by(bd_fast_subq.c.anchor_id, bd_fast_subq.c.cp_type)
            else:
                out_edges_bd: Any = sa_select(
                    col(Connection.source_id).label("anchor_id"),
                    col(Connection.target_id).label("cp_id"),
                ).where(col(Connection.source_id).in_(page_ids))

                in_edges_bd: Any = sa_select(
                    col(Connection.target_id).label("anchor_id"),
                    col(Connection.source_id).label("cp_id"),
                ).where(col(Connection.target_id).in_(page_ids))

                bd_edges = union_all(out_edges_bd, in_edges_bd).subquery()
                bd_stmt = (
                    sa_select(
                        bd_edges.c.anchor_id,
                        col(Entity.type),
                        func.count().label("cnt"),
                    )
                    .select_from(bd_edges)
                    .join(Entity, col(Entity.id) == bd_edges.c.cp_id)
                    .group_by(bd_edges.c.anchor_id, col(Entity.type))
                )
            for anchor_id, cp_type_raw, cnt in (await session.execute(bd_stmt)).all():
                cp_type_key = str(getattr(cp_type_raw, "value", cp_type_raw))
                breakdown_by_id.setdefault(anchor_id, {})[cp_type_key] = int(cnt)

        # 2. SQL Window Function Top-K per anchor entity
        sql_cap = max_connections_per_entity + 5
        if (
            entity_type == EntityType.person
            and connection_entity_type == EntityType.event
        ):
            # Ultra-fast index-only path: person -> event edges are strictly outgoing ATTENDED!
            # Uses ix_connection_src_label_fresh (source_id, label, freshness, weight, target_id)
            # with ZERO connection_pkey lookups and ZERO 8k-row Entity joins!
            att_order: list[Any] = (
                [
                    col(Connection.freshness).desc(),
                    col(Connection.weight).desc(),
                    col(Connection.id).asc(),
                ]
                if dynamic_connections
                else [
                    col(Connection.weight).desc(),
                    col(Connection.freshness).desc(),
                    col(Connection.id).asc(),
                ]
            )
            att_ranked = (
                sa_select(
                    col(Connection.source_id).label("anchor_id"),
                    col(Connection.id).label("conn_id"),
                    col(Connection.target_id).label("cp_id"),
                    func.row_number()
                    .over(
                        partition_by=col(Connection.source_id),
                        order_by=att_order,
                    )
                    .label("rn"),
                )
                .where(
                    and_(
                        col(Connection.source_id).in_(page_ids),
                        col(Connection.label) == ConnectionLabel.ATTENDED.value,
                    )
                )
                .subquery()
            )
            top_pair_rows = (
                await session.execute(
                    sa_select(
                        att_ranked.c.anchor_id,
                        att_ranked.c.conn_id,
                        att_ranked.c.cp_id,
                    ).where(att_ranked.c.rn <= sql_cap)
                )
            ).all()
        else:
            out_edges: Any = sa_select(
                col(Connection.source_id).label("anchor_id"),
                col(Connection.target_id).label("cp_id"),
                col(Connection.id).label("conn_id"),
                col(Connection.freshness).label("freshness"),
                col(Connection.weight).label("weight"),
                col(Connection.start_time).label("start_time"),
                col(Connection.end_time).label("end_time"),
            ).where(col(Connection.source_id).in_(page_ids))

            in_edges: Any = sa_select(
                col(Connection.target_id).label("anchor_id"),
                col(Connection.source_id).label("cp_id"),
                col(Connection.id).label("conn_id"),
                col(Connection.freshness).label("freshness"),
                col(Connection.weight).label("weight"),
                col(Connection.start_time).label("start_time"),
                col(Connection.end_time).label("end_time"),
            ).where(col(Connection.target_id).in_(page_ids))

            all_page_edges = union_all(out_edges, in_edges).subquery()

            recency_expr = func.coalesce(
                all_page_edges.c.end_time,
                all_page_edges.c.start_time,
                col(Entity.ended_at),
                col(Entity.published_at),
                col(Entity.occurred_at),
            )
            if dynamic_connections:
                window_order = [
                    all_page_edges.c.freshness.desc(),
                    all_page_edges.c.weight.desc(),
                    recency_expr.desc().nulls_last(),
                    all_page_edges.c.conn_id.asc(),
                ]
            else:
                window_order = [
                    all_page_edges.c.weight.desc(),
                    all_page_edges.c.freshness.desc(),
                    recency_expr.desc().nulls_last(),
                    all_page_edges.c.conn_id.asc(),
                ]

            ranked_stmt = (
                sa_select(
                    all_page_edges.c.anchor_id.label("anchor_id"),
                    all_page_edges.c.conn_id.label("conn_id"),
                    all_page_edges.c.cp_id.label("cp_id"),
                    func.row_number()
                    .over(
                        partition_by=all_page_edges.c.anchor_id,
                        order_by=window_order,
                    )
                    .label("rn"),
                )
                .select_from(all_page_edges)
                .join(Entity, col(Entity.id) == all_page_edges.c.cp_id)
            )
            if connection_entity_type is not None:
                ranked_stmt = ranked_stmt.where(
                    col(Entity.type) == connection_entity_type
                )

            ranked_subq = ranked_stmt.subquery()
            top_pair_rows = (
                await session.execute(
                    sa_select(
                        ranked_subq.c.anchor_id,
                        ranked_subq.c.conn_id,
                        ranked_subq.c.cp_id,
                    ).where(ranked_subq.c.rn <= sql_cap)
                )
            ).all()

        top_conn_ids = list({r[1] for r in top_pair_rows})
        top_cp_ids = list({r[2] for r in top_pair_rows} - set(page_map.keys()))

        conns_map: dict[uuid.UUID, Connection] = {}
        if top_conn_ids:
            for c_obj in (
                await session.exec(
                    select(Connection).where(col(Connection.id).in_(top_conn_ids))
                )
            ).all():
                conns_map[c_obj.id] = c_obj

        counterparts_map: dict[uuid.UUID, Entity] = dict(page_map)
        if top_cp_ids:
            for cp_obj in (
                await session.exec(select(Entity).where(col(Entity.id).in_(top_cp_ids)))
            ).all():
                counterparts_map[cp_obj.id] = cp_obj

        scored_by_anchor: dict[uuid.UUID, list[WeightedConnectionRead]] = {
            eid: [] for eid in page_ids
        }
        for anchor_id, conn_id, cp_id in top_pair_rows:
            anchor_ent = page_map.get(anchor_id)
            c = conns_map.get(conn_id)
            cp_ent = counterparts_map.get(cp_id)
            if anchor_ent is None or c is None or cp_ent is None:
                continue
            score = evaluate_connection_freshness(anchor_ent, c, cp_ent)
            use_persisted = c.weight_updated_at is not None and c.weight > 0.0
            eff_freshness = (
                round(float(c.freshness), 4) if use_persisted else score.freshness
            )
            eff_weight = round(float(c.weight), 4) if use_persisted else score.weight
            cp_type_key = str(getattr(cp_ent.type, "value", cp_ent.type))
            scored_by_anchor[anchor_id].append(
                WeightedConnectionRead(
                    id=c.id,
                    label=str(getattr(c.label, "value", c.label)),
                    description=c.description,
                    counterpart_id=cp_ent.id,
                    counterpart_name=cp_ent.name,
                    counterpart_type=EntityType(cp_type_key),
                    counterpart_description=cp_ent.description,
                    counterpart_url=cp_ent.url,
                    counterpart_publisher=cp_ent.publisher,
                    counterpart_country_code=cp_ent.country_code,
                    counterpart_country_name=cp_ent.country_name,
                    counterpart_city=cp_ent.city,
                    counterpart_occurred_at=cp_ent.occurred_at,
                    counterpart_ended_at=cp_ent.ended_at,
                    counterpart_published_at=cp_ent.published_at,
                    counterpart_source_updated_at=cp_ent.source_updated_at,
                    start_time=c.start_time,
                    end_time=c.end_time,
                    effective_at=score.effective_at,
                    freshness=eff_freshness,
                    weight=eff_weight,
                    is_ongoing=score.is_ongoing,
                )
            )

        for eid, items_list in scored_by_anchor.items():
            if dynamic_connections:
                items_list.sort(
                    key=lambda x: (
                        x.freshness,
                        x.weight,
                        x.effective_at or datetime.min,
                        x.counterpart_name,
                    ),
                    reverse=True,
                )
                fresh_items = [x for x in items_list if x.freshness >= 0.15]
                if fresh_items:
                    top_conns_by_id[eid] = fresh_items[:max_connections_per_entity]
                else:
                    fallback_cap = min(2, max_connections_per_entity, len(items_list))
                    top_conns_by_id[eid] = items_list[:fallback_cap]
            else:
                items_list.sort(
                    key=lambda x: (x.weight, x.freshness, x.counterpart_name),
                    reverse=True,
                )
                top_conns_by_id[eid] = items_list[:max_connections_per_entity]

    items: list[TRead] = []
    for obj in sliced:
        item = read_cls.model_validate(obj)
        if include_sources and hasattr(item, "sources"):
            item.sources = sources_by_id.get(obj.id, [])
        if include_connections and hasattr(item, "connection_breakdown"):
            item.connection_breakdown = breakdown_by_id.get(obj.id, {})
        if include_connections and hasattr(item, "top_connections"):
            item.top_connections = top_conns_by_id.get(obj.id, [])
        items.append(item)

    return PaginatedResponse(
        items=items,
        total=total,
        page=page,
        page_size=page_size,
        total_pages=total_pages,
        next_cursor=next_cursor,
    )


async def get_typed_entity(
    session: AsyncSession,
    entity_type: EntityType,
    entity_id: uuid.UUID,
    label: str,
) -> Entity:
    db_obj = await session.get(Entity, entity_id)
    if not db_obj or db_obj.type != entity_type:
        raise HTTPException(status_code=404, detail=f"{label} not found")
    return db_obj


async def get_typed_entity_detail(
    session: AsyncSession,
    entity_type: EntityType,
    entity_id: uuid.UUID,
    read_cls: type[TRead],
    label: str,
    *,
    include_sources: bool = False,
    include_connections: bool = False,
    max_connections: int = 100,
) -> TRead:
    """Return a single entity enriched with optional provenance sources and weighted links."""
    db_obj = await get_typed_entity(session, entity_type, entity_id, label)
    item = read_cls.model_validate(db_obj)

    if include_sources and hasattr(item, "sources"):
        src_rows = (
            await session.exec(
                select(SourceReference)
                .where(
                    (col(SourceReference.target_id) == entity_id)
                    & (col(SourceReference.target_type) == entity_type.value)
                )
                .order_by(col(SourceReference.source_name), col(SourceReference.url))
            )
        ).all()
        item.sources = [SourceReferenceRead.model_validate(s) for s in src_rows]

    if include_connections and hasattr(item, "top_connections"):
        conn_rows = list(
            (
                await session.exec(
                    select(Connection).where(
                        or_(
                            col(Connection.source_id) == entity_id,
                            col(Connection.target_id) == entity_id,
                        )
                    )
                )
            ).all()
        )
        counterpart_ids = {
            c.target_id if c.source_id == entity_id else c.source_id for c in conn_rows
        } - {entity_id}
        counterparts_map: dict[uuid.UUID, Entity] = {entity_id: db_obj}
        if counterpart_ids:
            cp_rows = (
                await session.exec(
                    select(Entity).where(col(Entity.id).in_(list(counterpart_ids)))
                )
            ).all()
            for cp in cp_rows:
                counterparts_map[cp.id] = cp

        # Batch fetch provenance links for both connections and counterpart entities
        conn_ids = [c.id for c in conn_rows]
        source_target_ids = list(set(conn_ids) | set(counterpart_ids))
        sources_by_target: dict[uuid.UUID, list[SourceReferenceRead]] = {}
        if include_sources and source_target_ids:
            rel_srcs = (
                await session.exec(
                    select(SourceReference)
                    .where(col(SourceReference.target_id).in_(source_target_ids))
                    .order_by(
                        col(SourceReference.source_name), col(SourceReference.url)
                    )
                )
            ).all()
            for s in rel_srcs:
                sources_by_target.setdefault(s.target_id, []).append(
                    SourceReferenceRead.model_validate(s)
                )

        breakdown: dict[str, int] = {}
        weighted: list[WeightedConnectionRead] = []
        for c in conn_rows:
            cp_id = c.target_id if c.source_id == entity_id else c.source_id
            cp_ent = counterparts_map.get(cp_id)
            if cp_ent is None:
                continue
            score = evaluate_connection_freshness(db_obj, c, cp_ent)
            cp_type_key = str(getattr(cp_ent.type, "value", cp_ent.type))
            breakdown[cp_type_key] = breakdown.get(cp_type_key, 0) + 1

            merged_sources: list[SourceReferenceRead] = []
            seen_urls: set[str] = set()
            for src_read in (
                *sources_by_target.get(c.id, []),
                *sources_by_target.get(cp_ent.id, []),
            ):
                if src_read.url not in seen_urls:
                    seen_urls.add(src_read.url)
                    merged_sources.append(src_read)

            weighted.append(
                WeightedConnectionRead(
                    id=c.id,
                    label=str(getattr(c.label, "value", c.label)),
                    description=c.description,
                    counterpart_id=cp_ent.id,
                    counterpart_name=cp_ent.name,
                    counterpart_type=EntityType(cp_type_key),
                    counterpart_description=cp_ent.description,
                    counterpart_url=cp_ent.url,
                    counterpart_publisher=cp_ent.publisher,
                    counterpart_country_code=cp_ent.country_code,
                    counterpart_country_name=cp_ent.country_name,
                    counterpart_city=cp_ent.city,
                    counterpart_occurred_at=cp_ent.occurred_at,
                    counterpart_ended_at=cp_ent.ended_at,
                    start_time=c.start_time,
                    end_time=c.end_time,
                    effective_at=score.effective_at,
                    freshness=score.freshness,
                    weight=score.weight,
                    is_ongoing=score.is_ongoing,
                    sources=merged_sources[:6],
                )
            )

        weighted.sort(
            key=lambda x: (x.weight, x.freshness, x.counterpart_name),
            reverse=True,
        )
        if hasattr(item, "connection_breakdown"):
            item.connection_breakdown = breakdown
        item.top_connections = weighted[:max_connections]

    return item


async def list_entity_connections_paginated(
    session: AsyncSession,
    entity_type: EntityType,
    entity_id: uuid.UUID,
    label: str,
    *,
    counterpart_type: EntityType | None = None,
    include_sources: bool = False,
    page: int = 1,
    page_size: int = 20,
) -> PaginatedResponse[WeightedConnectionRead]:
    """Database-paginated (SQL LIMIT/OFFSET + COUNT) listing of an entity's connections."""
    return await run_with_db_retry(
        session,
        lambda: _list_entity_connections_paginated_once(
            session,
            entity_type,
            entity_id,
            label,
            counterpart_type=counterpart_type,
            include_sources=include_sources,
            page=page,
            page_size=page_size,
        ),
        max_attempts=3,
        base_delay_seconds=0.05,
    )


async def _list_entity_connections_paginated_once(
    session: AsyncSession,
    entity_type: EntityType,
    entity_id: uuid.UUID,
    label: str,
    *,
    counterpart_type: EntityType | None = None,
    include_sources: bool = False,
    page: int = 1,
    page_size: int = 20,
) -> PaginatedResponse[WeightedConnectionRead]:
    db_obj = await get_typed_entity(session, entity_type, entity_id, label)

    # Check if this entity's connections have denormalized source_type/target_type populated.
    # Uses two index-only NULL span lookups on ix_conn_src_fast & ix_conn_dst_fast (< 1 ms!)
    # instead of scanning all edges via OR + PK index join.
    null_out = sa_select(col(Connection.id)).where(
        and_(
            col(Connection.source_id) == entity_id,
            col(Connection.target_type).is_(None),
        )
    )
    null_in = sa_select(col(Connection.id)).where(
        and_(
            col(Connection.target_id) == entity_id,
            col(Connection.source_type).is_(None),
        )
    )
    unbackfilled = (
        await session.execute(union_all(null_out, null_in).limit(1))
    ).first()
    use_denorm_fast_path = unbackfilled is None

    if use_denorm_fast_path:
        # Index-only columns from ix_conn_src_fast / ix_conn_dst_fast:
        # (source_id, target_type, weight, freshness, effective_at, id) — NO PK join!
        out_fast: Any = sa_select(
            col(Connection.id).label("conn_id"),
            col(Connection.weight).label("weight"),
            col(Connection.freshness).label("freshness"),
            col(Connection.effective_at).label("eff_at"),
        ).where(col(Connection.source_id) == entity_id)
        in_fast: Any = sa_select(
            col(Connection.id).label("conn_id"),
            col(Connection.weight).label("weight"),
            col(Connection.freshness).label("freshness"),
            col(Connection.effective_at).label("eff_at"),
        ).where(col(Connection.target_id) == entity_id)

        if counterpart_type is not None:
            out_fast = out_fast.where(
                col(Connection.target_type) == counterpart_type.value
            )
            in_fast = in_fast.where(
                col(Connection.source_type) == counterpart_type.value
            )

        fast_edges = union_all(out_fast, in_fast).subquery()

        count_key = f"conn_cnt:{entity_id}:{counterpart_type.value if counterpart_type else 'all'}"
        cached_total = connection_count_cache.get(count_key)
        if cached_total is not None:
            total = int(cached_total)
        else:
            total = int(
                (
                    await session.execute(
                        sa_select(func.count()).select_from(fast_edges)
                    )
                ).scalar_one()
            )
            connection_count_cache.set(count_key, total)
        total_pages = max(1, math.ceil(total / page_size))

        fast_page_stmt = (
            sa_select(fast_edges.c.conn_id)
            .order_by(
                fast_edges.c.weight.desc(),
                fast_edges.c.freshness.desc(),
                fast_edges.c.eff_at.desc().nulls_last(),
                fast_edges.c.conn_id.asc(),
            )
            .offset((page - 1) * page_size)
            .limit(page_size)
        )
        win_conn_ids_ordered = [
            row[0] for row in (await session.execute(fast_page_stmt)).all()
        ]
        page_rows: list[tuple[Connection, Entity]] = []
        if win_conn_ids_ordered:
            conns_by_id = {
                c.id: c
                for c in (
                    await session.exec(
                        select(Connection).where(
                            col(Connection.id).in_(win_conn_ids_ordered)
                        )
                    )
                ).all()
            }
            win_cp_ids = list(
                {
                    (c.target_id if c.source_id == entity_id else c.source_id)
                    for c in conns_by_id.values()
                }
            )
            cps_by_id = {
                e.id: e
                for e in (
                    await session.exec(
                        select(Entity).where(col(Entity.id).in_(win_cp_ids))
                    )
                ).all()
            }
            for cid in win_conn_ids_ordered:
                c_obj = conns_by_id.get(cid)
                if c_obj is None:
                    continue
                cp_id = (
                    c_obj.target_id if c_obj.source_id == entity_id else c_obj.source_id
                )
                cp_obj = cps_by_id.get(cp_id)
                if cp_obj is not None:
                    page_rows.append((c_obj, cp_obj))
    else:
        outgoing: Any = sa_select(
            col(Connection.id).label("conn_id"),
            col(Connection.target_id).label("cp_id"),
            col(Connection.weight).label("weight"),
            col(Connection.freshness).label("freshness"),
            col(Connection.start_time).label("start_time"),
            col(Connection.end_time).label("end_time"),
        ).where(col(Connection.source_id) == entity_id)

        incoming: Any = sa_select(
            col(Connection.id).label("conn_id"),
            col(Connection.source_id).label("cp_id"),
            col(Connection.weight).label("weight"),
            col(Connection.freshness).label("freshness"),
            col(Connection.start_time).label("start_time"),
            col(Connection.end_time).label("end_time"),
        ).where(col(Connection.target_id) == entity_id)

        edge_subq = union_all(outgoing, incoming).subquery()

        count_key = f"conn_cnt:{entity_id}:{counterpart_type.value if counterpart_type else 'all'}"
        cached_total = connection_count_cache.get(count_key)
        if cached_total is not None:
            total = int(cached_total)
        else:
            if counterpart_type is None:
                count_stmt = sa_select(func.count()).select_from(edge_subq)
            else:
                count_stmt = (
                    sa_select(func.count())
                    .select_from(edge_subq)
                    .join(Entity, col(Entity.id) == edge_subq.c.cp_id)
                    .where(col(Entity.type) == counterpart_type)
                )
            total = int((await session.execute(count_stmt)).scalar_one())
            connection_count_cache.set(count_key, total)
        total_pages = max(1, math.ceil(total / page_size))

        recency_expr = func.coalesce(
            edge_subq.c.end_time,
            edge_subq.c.start_time,
            col(Entity.ended_at),
            col(Entity.published_at),
            col(Entity.occurred_at),
        )
        id_page_stmt = (
            sa_select(edge_subq.c.conn_id, Entity)
            .select_from(edge_subq)
            .join(Entity, col(Entity.id) == edge_subq.c.cp_id)
        )
        if counterpart_type is not None:
            id_page_stmt = id_page_stmt.where(col(Entity.type) == counterpart_type)
        id_page_stmt = (
            id_page_stmt.order_by(
                edge_subq.c.weight.desc(),
                edge_subq.c.freshness.desc(),
                recency_expr.desc().nulls_last(),
                col(Entity.name).asc(),
                edge_subq.c.conn_id.asc(),
            )
            .offset((page - 1) * page_size)
            .limit(page_size)
        )

        ranked_rows = list((await session.execute(id_page_stmt)).all())
        page_rows = []
        if ranked_rows:
            win_conn_ids = list({r[0] for r in ranked_rows})
            conns_by_id = {
                c.id: c
                for c in (
                    await session.exec(
                        select(Connection).where(col(Connection.id).in_(win_conn_ids))
                    )
                ).all()
            }
            for cid, cp_obj in ranked_rows:
                c_obj = conns_by_id.get(cid)
                if c_obj is not None:
                    page_rows.append((c_obj, cp_obj))

    sources_by_target: dict[uuid.UUID, list[SourceReferenceRead]] = {}
    if include_sources and page_rows:
        target_ids = list({c.id for c, _ in page_rows} | {cp.id for _, cp in page_rows})
        rel_srcs = (
            await session.exec(
                select(SourceReference)
                .where(col(SourceReference.target_id).in_(target_ids))
                .order_by(col(SourceReference.source_name), col(SourceReference.url))
            )
        ).all()
        for src in rel_srcs:
            sources_by_target.setdefault(src.target_id, []).append(
                SourceReferenceRead.model_validate(src)
            )

    items: list[WeightedConnectionRead] = []
    for c, cp_ent in page_rows:
        score = evaluate_connection_freshness(db_obj, c, cp_ent)
        use_persisted = c.weight_updated_at is not None and c.weight > 0.0
        eff_freshness = (
            round(float(c.freshness), 4) if use_persisted else score.freshness
        )
        eff_weight = round(float(c.weight), 4) if use_persisted else score.weight
        cp_type_key = str(getattr(cp_ent.type, "value", cp_ent.type))

        merged_sources: list[SourceReferenceRead] = []
        if include_sources:
            seen_urls: set[str] = set()
            for src_read in (
                *sources_by_target.get(c.id, []),
                *sources_by_target.get(cp_ent.id, []),
            ):
                if src_read.url not in seen_urls:
                    seen_urls.add(src_read.url)
                    merged_sources.append(src_read)

        items.append(
            WeightedConnectionRead(
                id=c.id,
                label=str(getattr(c.label, "value", c.label)),
                description=c.description,
                counterpart_id=cp_ent.id,
                counterpart_name=cp_ent.name,
                counterpart_type=EntityType(cp_type_key),
                counterpart_description=cp_ent.description,
                counterpart_url=cp_ent.url,
                counterpart_publisher=cp_ent.publisher,
                counterpart_country_code=cp_ent.country_code,
                counterpart_country_name=cp_ent.country_name,
                counterpart_city=cp_ent.city,
                counterpart_occurred_at=cp_ent.occurred_at,
                counterpart_ended_at=cp_ent.ended_at,
                counterpart_published_at=cp_ent.published_at,
                counterpart_source_updated_at=cp_ent.source_updated_at,
                start_time=c.start_time,
                end_time=c.end_time,
                effective_at=score.effective_at,
                freshness=eff_freshness,
                weight=eff_weight,
                is_ongoing=score.is_ongoing,
                sources=merged_sources[:6],
            )
        )

    return PaginatedResponse(
        items=items,
        total=total,
        page=page,
        page_size=page_size,
        total_pages=total_pages,
    )


async def update_typed_entity(
    session: AsyncSession,
    entity_type: EntityType,
    entity_id: uuid.UUID,
    data: EntityBase,
    label: str,
) -> Entity:
    db_obj = await get_typed_entity(session, entity_type, entity_id, label)
    db_obj.name = data.name
    db_obj.description = data.description
    if data.url is not None:
        db_obj.url = data.url
    if data.publisher is not None:
        db_obj.publisher = data.publisher
    if data.country_code is not None:
        db_obj.country_code = data.country_code.upper()
    if data.country_name is not None:
        db_obj.country_name = data.country_name
    if data.region is not None:
        db_obj.region = data.region
    if data.city is not None:
        db_obj.city = data.city
    if data.latitude is not None:
        db_obj.latitude = data.latitude
    if data.longitude is not None:
        db_obj.longitude = data.longitude
    if data.place_kind is not None:
        db_obj.place_kind = data.place_kind
    if data.occurred_at is not None:
        db_obj.occurred_at = data.occurred_at
    if data.ended_at is not None:
        db_obj.ended_at = data.ended_at
    if data.published_at is not None:
        db_obj.published_at = data.published_at
    if data.source_updated_at is not None:
        db_obj.source_updated_at = data.source_updated_at
    if data.external_id is not None:
        db_obj.external_id = data.external_id
    # Mark as manual so future automated ingestion refreshes preserve user edits
    db_obj.origin = "manual"

    session.add(db_obj)
    await session.commit()
    await session.refresh(db_obj)
    invalidate_entity_caches()
    return db_obj


async def delete_typed_entity(
    session: AsyncSession,
    entity_type: EntityType,
    entity_id: uuid.UUID,
    label: str,
) -> dict[str, str]:
    db_obj = await get_typed_entity(session, entity_type, entity_id, label)

    # Collect neighbor IDs before cascade delete so their relevance scores stay accurate
    neighbor_conns = (
        await session.exec(
            select(Connection).where(
                or_(
                    col(Connection.source_id) == entity_id,
                    col(Connection.target_id) == entity_id,
                )
            )
        )
    ).all()
    affected_neighbors = list(
        {
            c.target_id if c.source_id == entity_id else c.source_id
            for c in neighbor_conns
        }
        - {entity_id}
    )

    # Cascade delete connections and provenance links in set-based SQL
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
    await session.delete(db_obj)
    await session.commit()
    invalidate_entity_caches()
    if affected_neighbors:
        await recompute_entity_scores(session, affected_neighbors)
    return {"message": f"{label} and associated connections deleted successfully"}
