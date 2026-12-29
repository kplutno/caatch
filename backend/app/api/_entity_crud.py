"""Shared SQL-native CRUD, pagination, cursor, and time-filter helpers for Entity."""

import base64
import json
import math
import re
import uuid
from datetime import datetime
from typing import Any, Literal, TypeVar

from fastapi import HTTPException
from sqlalchemy import and_, case, delete, func, or_, tuple_, union_all
from sqlalchemy import select as sa_select
from sqlalchemy.orm import aliased
from sqlmodel import col, select
from sqlmodel.ext.asyncio.session import AsyncSession

from app.models.connection import ALLOWED_CONNECTIONS, Connection, ConnectionLabel
from app.models.entity import Entity, EntityBase, EntityType
from app.models.pagination import PaginatedResponse
from app.models.person import WeightedConnectionRead
from app.models.projections import (
    EventMentionProjection,
    PersonFeedProjection,
    PersonFeedScopeMeta,
    PersonFeedScopeRank,
)
from app.models.source import SourceReference, SourceReferenceRead
from app.services.article_grouping import group_article_mentions
from app.services.db_resilience import run_with_db_retry
from app.services.dirty_queue import enqueue_dirty_work
from app.services.event_ranking import PersonEventSort, rank_person_events_smart
from app.services.freshness import evaluate_connection_freshness
from app.services.geo_scopes import resolve_country_codes

SortOrder = Literal["name", "freshness", "relevance"]

TRead = TypeVar("TRead", bound=EntityBase)

_STALENESS_INTERVAL_RE = re.compile(r"^-\d+(?:ms|s)$")


def resolve_entity_locale(
    name: str,
    description: str | None,
    i18n_json: str | None,
    lang: str | None,
) -> tuple[str, str | None]:
    """Overlay localized `(name, description)` from `entity.i18n_json` when `?lang=` is requested."""
    if not lang or not i18n_json:
        return name, description
    code = lang.strip().lower().split("-")[0].split("_")[0]
    if not code:
        return name, description
    try:
        parsed = json.loads(i18n_json)
    except (TypeError, ValueError):
        return name, description
    if not isinstance(parsed, dict):
        return name, description
    entry = parsed.get(code)
    if not isinstance(entry, dict):
        return name, description
    loc_name = entry.get("name")
    loc_desc = entry.get("description")
    return (
        str(loc_name) if isinstance(loc_name, str) and loc_name.strip() else name,
        str(loc_desc)
        if isinstance(loc_desc, str) and loc_desc.strip()
        else description,
    )


def _allowed_edge_directions(
    entity_type: EntityType,
    counterpart_type: EntityType | None,
) -> tuple[bool, bool]:
    """Return `(can_be_outgoing, can_be_incoming)` permitted by `ALLOWED_CONNECTIONS`."""
    if counterpart_type is None:
        can_out = bool(ALLOWED_CONNECTIONS.get(entity_type))
        can_in = any(
            entity_type in targets
            for rules in ALLOWED_CONNECTIONS.values()
            for targets in rules.values()
        )
        return can_out, can_in
    can_out = any(
        counterpart_type in targets
        for targets in ALLOWED_CONNECTIONS.get(entity_type, {}).values()
    )
    can_in = any(
        entity_type in targets
        for targets in ALLOWED_CONNECTIONS.get(counterpart_type, {}).values()
    )
    return can_out, can_in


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
        is_fictional=data.is_fictional,
        is_journalist=data.is_journalist,
        is_parent_event=data.is_parent_event,
        parent_event_id=data.parent_event_id,
        event_size=data.event_size,
        event_scope=data.event_scope,
        subevent_count=data.subevent_count,
        origin="manual",
    )
    session.add(db_obj)
    await session.commit()
    await session.refresh(db_obj)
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
    is_fictional: bool | None = None,
    is_journalist: bool | None = None,
    include_hidden_media: bool = False,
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
            is_fictional=is_fictional,
            is_journalist=is_journalist,
            include_hidden_media=include_hidden_media,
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
    is_fictional: bool | None = None,
    is_journalist: bool | None = None,
    include_hidden_media: bool = False,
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
    # Batch-precomputed homepage feed fast-path (ZERO COUNT(*), ZERO joins, ZERO CPU work!):
    # Reads a single contiguous PK range from `person_feed_scope_rank JOIN person_feed_scope_meta`
    # materialized offline by the `caatch-precompute-worker` Kubernetes CronJob.
    normalized_scope = (scope or "WORLD").strip().upper()
    if normalized_scope == "USA":
        normalized_scope = "US"
    can_use_scope_projection = (
        entity_type == EntityType.person
        and sort == "relevance"
        and is_journalist is False
        and not search
        and is_fictional is None
        and country is None
        and region is None
        and city is None
        and occurred_from is None
        and occurred_to is None
        and not include_sources
        and not include_breakdown
        and cursor is None
        and normalized_scope in {"WORLD", "EUROPE", "US", "POLAND"}
        and (
            not include_connections
            or (connection_entity_type == EntityType.event and dynamic_connections)
        )
    )
    if can_use_scope_projection:
        rank_start = (page - 1) * page_size + 1
        rank_end = page * page_size
        proj_page_stmt = (
            sa_select(
                col(PersonFeedScopeRank.payload_json),
                col(PersonFeedScopeMeta.total_count),
                col(PersonFeedScopeMeta.materialized_count),
            )
            .join(
                PersonFeedScopeMeta,
                col(PersonFeedScopeMeta.scope_key)
                == col(PersonFeedScopeRank.scope_key),
            )
            .where(
                and_(
                    col(PersonFeedScopeRank.scope_key) == normalized_scope,
                    col(PersonFeedScopeRank.rank_order) >= rank_start,
                    col(PersonFeedScopeRank.rank_order) <= rank_end,
                )
            )
            .order_by(col(PersonFeedScopeRank.rank_order).asc())
        )
        proj_page_rows = (await session.execute(proj_page_stmt)).all()
        if proj_page_rows:
            proj_total = int(proj_page_rows[0][1])
            proj_items: list[TRead] = []
            for raw_json, _tot, _mat in proj_page_rows:
                parsed = read_cls.model_validate_json(raw_json)
                if hasattr(parsed, "top_connections"):
                    if not include_connections:
                        parsed.top_connections = []
                    elif len(parsed.top_connections) > max_connections_per_entity:
                        parsed.top_connections = parsed.top_connections[
                            :max_connections_per_entity
                        ]
                proj_items.append(parsed)
            return PaginatedResponse(
                items=proj_items,
                total=proj_total,
                page=page,
                page_size=page_size,
                total_pages=max(1, math.ceil(proj_total / page_size)),
                next_cursor=None,
            )

    conditions = [col(Entity.type) == entity_type]
    if entity_type == EntityType.publication and not include_hidden_media:
        conditions.append(col(Entity.media_hidden) == False)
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
    if is_fictional is not None:
        conditions.append(col(Entity.is_fictional) == is_fictional)
    if is_journalist is not None:
        conditions.append(col(Entity.is_journalist) == is_journalist)

    base_filter = and_(*conditions)
    search_trimmed = (search or "").strip()
    use_trigram_cte = len(search_trimmed) >= 3 and not (cursor and sort == "name")

    if use_trigram_cte:
        # Force CockroachDB/PostgreSQL to resolve the trigram GIN inverted index
        # (`ix_entity_type_name_trgm`) BEFORE sorting by relevance/freshness, and
        # return total count in the SAME query via `count(*) OVER ()` (2-17 ms vs 6.9s).
        dialect_name = session.get_bind().dialect.name
        matched_cte = sa_select(Entity).where(base_filter).cte("matched_entities")
        if dialect_name in {"cockroachdb", "postgresql"}:
            matched_cte = matched_cte.prefix_with("MATERIALIZED")
        matched_ent = aliased(Entity, matched_cte)

        search_stmt = sa_select(
            matched_ent,
            func.count().over().label("total_cnt"),
        )
        if sort == "freshness":
            search_stmt = search_stmt.order_by(
                func.coalesce(
                    col(matched_ent.published_at), col(matched_ent.occurred_at)
                )
                .desc()
                .nulls_last(),
                col(matched_ent.ingested_at).desc().nulls_last(),
                col(matched_ent.id).asc(),
            )
        elif sort == "relevance":
            search_stmt = search_stmt.order_by(
                col(matched_ent.relevance_score).desc(),
                col(matched_ent.connection_count).desc(),
                col(matched_ent.id).desc(),
            )
        else:
            search_stmt = search_stmt.order_by(
                col(matched_ent.name).asc(), col(matched_ent.id).asc()
            )
        search_stmt = search_stmt.offset((page - 1) * page_size).limit(page_size)
        raw_rows = (await session.execute(search_stmt)).all()
        sliced = [row[0] for row in raw_rows]
        if raw_rows:
            total = int(raw_rows[0][1])
        elif page == 1:
            total = 0
        else:
            total = int(
                (
                    await session.exec(
                        select(func.count()).select_from(Entity).where(base_filter)
                    )
                ).one()
            )
        total_pages = max(1, math.ceil(total / page_size))
        has_more = page * page_size < total
        next_cursor = (
            encode_cursor(sliced[-1].name, sliced[-1].id)
            if sort == "name" and has_more and sliced
            else None
        )
    else:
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
            total = int(
                (
                    await session.exec(
                        select(func.count()).select_from(Entity).where(base_filter)
                    )
                ).one()
            )
            total_pages = max(1, math.ceil(total / page_size))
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
            if page == 1 and len(sliced) < page_size:
                # Short first page => exact total known with ZERO COUNT(*) query!
                total = len(sliced)
            else:
                total = int(
                    (
                        await session.exec(
                            select(func.count()).select_from(Entity).where(base_filter)
                        )
                    ).one()
                )
            total_pages = max(1, math.ceil(total / page_size))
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

        # Precomputed Read Projection fast-path (written offline by ingestion worker):
        # 1 primary-key batch lookup -> ZERO SQL window functions, ZERO Python freshness/MMR!
        proj_ids_hit: set[uuid.UUID] = set()
        if (
            entity_type == EntityType.person
            and connection_entity_type == EntityType.event
            and dynamic_connections
        ):
            proj_rows = (
                await session.exec(
                    select(PersonFeedProjection).where(
                        col(PersonFeedProjection.person_id).in_(page_ids)
                    )
                )
            ).all()
            for pr in proj_rows:
                try:
                    raw_events = json.loads(pr.top_events_json or "[]")
                    raw_bd = json.loads(pr.connection_breakdown_json or "{}")
                    if isinstance(raw_events, list) and isinstance(raw_bd, dict):
                        top_conns_by_id[pr.person_id] = [
                            WeightedConnectionRead.model_validate(item)
                            for item in raw_events[:max_connections_per_entity]
                        ]
                        if include_breakdown:
                            breakdown_by_id[pr.person_id] = {
                                str(k): int(v) for k, v in raw_bd.items()
                            }
                        proj_ids_hit.add(pr.person_id)
                except (TypeError, ValueError):
                    continue

        fallback_ids = [eid for eid in page_ids if eid not in proj_ids_hit]
        if fallback_ids:
            # Fallback for newly created rows before the 2-min precompute worker runs
            page_ids = fallback_ids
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
                for anchor_id, cp_type_raw, cnt in (
                    await session.execute(bd_stmt)
                ).all():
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
                        col(Connection.id).desc(),
                    ]
                    if dynamic_connections
                    else [
                        col(Connection.weight).desc(),
                        col(Connection.freshness).desc(),
                        col(Connection.id).desc(),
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
                    await session.exec(
                        select(Entity).where(col(Entity.id).in_(top_cp_ids))
                    )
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
                eff_weight = (
                    round(float(c.weight), 4) if use_persisted else score.weight
                )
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
                        counterpart_is_parent_event=cp_ent.is_parent_event,
                        counterpart_parent_event_id=cp_ent.parent_event_id,
                        counterpart_event_size=cp_ent.event_size,
                        counterpart_event_scope=cp_ent.event_scope,
                        counterpart_subevent_count=cp_ent.subevent_count,
                        start_time=c.start_time,
                        end_time=c.end_time,
                        effective_at=score.effective_at,
                        freshness=eff_freshness,
                        weight=eff_weight,
                        is_ongoing=score.is_ongoing,
                    )
                )

            for eid, items_list in scored_by_anchor.items():
                present_parent_ids = {
                    x.counterpart_id
                    for x in items_list
                    if x.counterpart_is_parent_event
                }
                if present_parent_ids:
                    items_list = [
                        x
                        for x in items_list
                        if not (
                            x.counterpart_parent_event_id is not None
                            and x.counterpart_parent_event_id in present_parent_ids
                        )
                    ]
                if dynamic_connections:
                    # Under the dual-horizon curve, freshness >= 0.18 cleanly covers ~7 days
                    # of recent news while filtering out archival/historical items to the fallback cap.
                    fresh_items = [x for x in items_list if x.freshness >= 0.18]
                    if fresh_items:
                        top_conns_by_id[eid] = rank_person_events_smart(
                            fresh_items,
                            sort_mode="smart",
                            limit=max_connections_per_entity,
                        )
                    else:
                        fallback_cap = min(
                            2, max_connections_per_entity, len(items_list)
                        )
                        top_conns_by_id[eid] = rank_person_events_smart(
                            items_list,
                            sort_mode="smart",
                            limit=fallback_cap,
                        )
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
    lang: str | None = None,
) -> TRead:
    """Return a single entity enriched with optional provenance sources and weighted links."""
    db_obj = await get_typed_entity(session, entity_type, entity_id, label)
    item = read_cls.model_validate(db_obj)
    if lang:
        loc_name, loc_desc = resolve_entity_locale(
            item.name, item.description, db_obj.i18n_json, lang
        )
        item.name = loc_name
        item.description = loc_desc

    if db_obj.parent_event_id is not None and hasattr(item, "parent_event_name"):
        parent_ent = await session.get(Entity, db_obj.parent_event_id)
        if parent_ent is not None:
            item.parent_event_name = parent_ent.name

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
            if cp_ent.type == EntityType.publication and cp_ent.media_hidden:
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
                    counterpart_is_parent_event=cp_ent.is_parent_event,
                    counterpart_parent_event_id=cp_ent.parent_event_id,
                    counterpart_event_size=cp_ent.event_size,
                    counterpart_event_scope=cp_ent.event_scope,
                    counterpart_subevent_count=cp_ent.subevent_count,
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
    group_duplicate_articles: bool = False,
    event_sort: PersonEventSort | None = None,
    major_events_only: bool = False,
    storylines_only: bool = False,
    lang: str | None = None,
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
            group_duplicate_articles=group_duplicate_articles,
            event_sort=event_sort,
            major_events_only=major_events_only,
            storylines_only=storylines_only,
            lang=lang,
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
    group_duplicate_articles: bool = False,
    event_sort: PersonEventSort | None = None,
    major_events_only: bool = False,
    storylines_only: bool = False,
    lang: str | None = None,
    page: int = 1,
    page_size: int = 20,
) -> PaginatedResponse[WeightedConnectionRead]:
    db_obj = await get_typed_entity(session, entity_type, entity_id, label)

    can_out, can_in = _allowed_edge_directions(entity_type, counterpart_type)
    if not can_out and not can_in:
        return PaginatedResponse(
            items=[],
            total=0,
            page=page,
            page_size=page_size,
            total_pages=1,
        )

    # Check whether this entity's connections have denormalized source_type/target_type populated.
    null_checks: list[Any] = []
    if can_out:
        null_checks.append(
            sa_select(col(Connection.id)).where(
                and_(
                    col(Connection.source_id) == entity_id,
                    col(Connection.target_type).is_(None),
                )
            )
        )
    if can_in:
        null_checks.append(
            sa_select(col(Connection.id)).where(
                and_(
                    col(Connection.target_id) == entity_id,
                    col(Connection.source_type).is_(None),
                )
            )
        )
    if len(null_checks) == 2:
        null_stmt: Any = union_all(*null_checks).limit(1)
    else:
        null_stmt = null_checks[0].limit(1)
    unbackfilled = (await session.execute(null_stmt)).first()
    # Publications require SQL-level `media_hidden = false` filtering so unrated / filtered-out
    # media outlets remain stored and processed in the graph while stay hidden from the UI.
    use_denorm_fast_path = (
        unbackfilled is None and counterpart_type != EntityType.publication
    )

    offset = (page - 1) * page_size
    top_cap = offset + page_size

    # Fast SQL-native Storylines-only / Big-events path for Person Detail Events tab:
    # Single indexed join returning Storylines only (when storylines_only=True) or top-level
    # storylines + big events (when major_events_only=True).
    if (
        (storylines_only or major_events_only)
        and entity_type == EntityType.person
        and counterpart_type == EntityType.event
    ):
        event_filter_cond: Any = (
            (col(Entity.is_parent_event) == True)
            if storylines_only
            else or_(
                col(Entity.is_parent_event) == True,
                and_(
                    col(Entity.parent_event_id).is_(None),
                    or_(
                        col(Entity.event_size).in_(["major", "medium"]),
                        col(Entity.connection_count) >= 5,
                    ),
                ),
            )
        )
        major_order: list[Any] = [
            col(Entity.is_parent_event).desc(),
            func.coalesce(
                col(Connection.smart_rank_score), col(Connection.weight)
            ).desc(),
            col(Entity.subevent_count).desc(),
            col(Connection.weight).desc(),
            col(Connection.id).desc(),
        ]
        major_stmt = (
            sa_select(
                Connection,
                Entity,
                func.count().over().label("total_cnt"),
            )
            .join(Entity, col(Entity.id) == col(Connection.target_id))
            .where(
                and_(
                    col(Connection.source_id) == entity_id,
                    col(Connection.label) == ConnectionLabel.ATTENDED.value,
                    col(Entity.type) == EntityType.event,
                    event_filter_cond,
                )
            )
            .order_by(*major_order)
            .offset(offset)
            .limit(page_size)
        )
        major_raw = list((await session.execute(major_stmt)).all())
        if not major_raw and page == 1 and not storylines_only:
            fallback_stmt = (
                sa_select(
                    Connection,
                    Entity,
                    func.count().over().label("total_cnt"),
                )
                .join(Entity, col(Entity.id) == col(Connection.target_id))
                .where(
                    and_(
                        col(Connection.source_id) == entity_id,
                        col(Connection.label) == ConnectionLabel.ATTENDED.value,
                        col(Entity.type) == EntityType.event,
                        col(Entity.parent_event_id).is_(None),
                    )
                )
                .order_by(*major_order)
                .offset(offset)
                .limit(page_size)
            )
            major_raw = list((await session.execute(fallback_stmt)).all())

        major_total = int(major_raw[0][2]) if major_raw else 0
        major_items: list[WeightedConnectionRead] = []
        for c_row, ev_ent, _cnt in major_raw:
            sc = evaluate_connection_freshness(db_obj, c_row, ev_ent)
            use_persisted = c_row.weight_updated_at is not None and c_row.weight > 0.0
            ev_name, ev_desc = resolve_entity_locale(
                ev_ent.name, ev_ent.description, ev_ent.i18n_json, lang
            )
            major_items.append(
                WeightedConnectionRead(
                    id=c_row.id,
                    label=str(getattr(c_row.label, "value", c_row.label)),
                    description=c_row.description,
                    counterpart_id=ev_ent.id,
                    counterpart_name=ev_name,
                    counterpart_type=EntityType.event,
                    counterpart_description=ev_desc,
                    counterpart_url=ev_ent.url,
                    counterpart_publisher=ev_ent.publisher,
                    counterpart_country_code=ev_ent.country_code,
                    counterpart_country_name=ev_ent.country_name,
                    counterpart_city=ev_ent.city,
                    counterpart_occurred_at=ev_ent.occurred_at,
                    counterpart_ended_at=ev_ent.ended_at,
                    counterpart_published_at=ev_ent.published_at,
                    counterpart_source_updated_at=ev_ent.source_updated_at,
                    counterpart_is_parent_event=ev_ent.is_parent_event,
                    counterpart_parent_event_id=ev_ent.parent_event_id,
                    counterpart_event_size=ev_ent.event_size,
                    counterpart_event_scope=ev_ent.event_scope,
                    counterpart_subevent_count=ev_ent.subevent_count,
                    start_time=c_row.start_time,
                    end_time=c_row.end_time,
                    effective_at=sc.effective_at,
                    freshness=(
                        round(float(c_row.freshness), 4)
                        if use_persisted
                        else sc.freshness
                    ),
                    weight=(
                        round(float(c_row.weight), 4) if use_persisted else sc.weight
                    ),
                    is_ongoing=sc.is_ongoing,
                    sources=[],
                )
            )
        return PaginatedResponse(
            items=major_items,
            total=major_total,
            page=page,
            page_size=page_size,
            total_pages=max(1, math.ceil(major_total / page_size)),
        )

    use_article_grouping = (
        group_duplicate_articles and counterpart_type == EntityType.publication
    )

    # Precomputed EventMentionProjection fast-path (written offline by ingestion worker):
    # 1 indexed range scan -> ZERO runtime URL canonicalization, headline grouping, or 128-dim cosine!
    if use_article_grouping and entity_type == EntityType.event:
        proj_stmt = (
            sa_select(
                col(EventMentionProjection.payload_json),
                func.count().over().label("total_cnt"),
            )
            .where(col(EventMentionProjection.event_id) == entity_id)
            .order_by(col(EventMentionProjection.group_rank).asc())
            .offset(offset)
            .limit(page_size)
        )
        proj_rows = (await session.execute(proj_stmt)).all()
        if proj_rows:
            proj_total = int(proj_rows[0][1])
            proj_items = [
                WeightedConnectionRead.model_validate_json(row[0]) for row in proj_rows
            ]
            return PaginatedResponse(
                items=proj_items,
                total=proj_total,
                page=page,
                page_size=page_size,
                total_pages=max(1, math.ceil(proj_total / page_size)),
            )

        # Fallback for unprojected Parent Events: aggregate publications across direct + child sub-events
        if db_obj.is_parent_event:
            child_ids = list(
                (
                    await session.exec(
                        select(col(Entity.id)).where(
                            and_(
                                col(Entity.type) == EntityType.event,
                                col(Entity.parent_event_id) == entity_id,
                            )
                        )
                    )
                ).all()
            )
            member_ids = [entity_id, *child_ids]
            pub_rows = (
                await session.execute(
                    sa_select(Connection, Entity)
                    .join(Entity, col(Entity.id) == col(Connection.source_id))
                    .where(
                        and_(
                            col(Connection.target_id).in_(member_ids),
                            col(Entity.type) == EntityType.publication,
                            col(Entity.media_hidden) == False,
                        )
                    )
                    .order_by(
                        col(Connection.weight).desc(),
                        col(Connection.freshness).desc(),
                        col(Connection.effective_at).desc().nulls_last(),
                    )
                    .limit(250)
                )
            ).all()
            seen_pubs: set[uuid.UUID] = set()
            parent_items: list[WeightedConnectionRead] = []
            for c_row, pub_ent in pub_rows:
                if pub_ent.id in seen_pubs:
                    continue
                seen_pubs.add(pub_ent.id)
                sc = evaluate_connection_freshness(db_obj, c_row, pub_ent)
                parent_items.append(
                    WeightedConnectionRead(
                        id=c_row.id,
                        label=str(getattr(c_row.label, "value", c_row.label)),
                        description=c_row.description,
                        counterpart_id=pub_ent.id,
                        counterpart_name=pub_ent.name,
                        counterpart_type=EntityType.publication,
                        counterpart_description=pub_ent.description,
                        counterpart_url=pub_ent.url,
                        counterpart_publisher=pub_ent.publisher,
                        counterpart_country_code=pub_ent.country_code,
                        counterpart_country_name=pub_ent.country_name,
                        counterpart_city=pub_ent.city,
                        counterpart_occurred_at=pub_ent.occurred_at,
                        counterpart_ended_at=pub_ent.ended_at,
                        counterpart_published_at=pub_ent.published_at,
                        counterpart_source_updated_at=pub_ent.source_updated_at,
                        start_time=c_row.start_time,
                        end_time=c_row.end_time,
                        effective_at=sc.effective_at,
                        freshness=round(float(c_row.freshness or sc.freshness), 4),
                        weight=round(float(c_row.weight or sc.weight), 4),
                        is_ongoing=sc.is_ongoing,
                    )
                )
            grouped_parent = group_article_mentions(parent_items)
            p_total = len(grouped_parent)
            return PaginatedResponse(
                items=grouped_parent[offset : offset + page_size],
                total=p_total,
                page=page,
                page_size=page_size,
                total_pages=max(1, math.ceil(p_total / page_size)),
            )

    use_precomputed_smart_rank = False
    if (
        entity_type == EntityType.person
        and counterpart_type == EntityType.event
        and event_sort == "smart"
        and use_denorm_fast_path
    ):
        has_smart = (
            await session.execute(
                sa_select(col(Connection.id))
                .where(
                    and_(
                        col(Connection.source_id) == entity_id,
                        col(Connection.target_type) == EntityType.event.value,
                        col(Connection.smart_rank_score) > 0.0,
                    )
                )
                .limit(1)
            )
        ).first()
        use_precomputed_smart_rank = has_smart is not None

    use_smart_event_sort = (
        entity_type == EntityType.person
        and counterpart_type == EntityType.event
        and event_sort == "smart"
        and not use_precomputed_smart_rank
        and offset < 180
    )
    use_recent_event_sort = (
        entity_type == EntityType.person
        and counterpart_type == EntityType.event
        and event_sort == "recent"
    )

    if use_article_grouping:
        fetch_offset = 0
        fetch_limit = min(max(top_cap * 3, 80), 250)
    elif use_smart_event_sort:
        fetch_offset = 0
        fetch_limit = min(max(top_cap * 2, 45), 180)
    else:
        fetch_offset = offset
        fetch_limit = page_size
    fetch_top_cap = fetch_offset + fetch_limit

    if use_denorm_fast_path:
        # Ultra-fast all-DESC revscan path:
        # - Single-direction tabs (e.g. person->event via ix_conn_src_smart / ix_conn_src_fast,
        #   person<-publication via ix_conn_dst_fast) read ONLY `fetch_limit` KV rows!
        # - Bidirectional tabs (e.g. All tab via ix_conn_src_all / ix_conn_dst_all)
        #   push `ORDER BY ... LIMIT (fetch_offset + fetch_limit)` into EACH branch before
        #   UNION ALL, reading at most `2 * fetch_top_cap` KV rows instead of
        #   scanning all 5,000+ edges!
        # - Hydrates (Connection, Entity) in a SINGLE CTE round trip!
        out_conds: list[Any] = [col(Connection.source_id) == entity_id]
        in_conds: list[Any] = [col(Connection.target_id) == entity_id]
        if counterpart_type is not None:
            out_conds.append(col(Connection.target_type) == counterpart_type.value)
            in_conds.append(col(Connection.source_type) == counterpart_type.value)

        if use_precomputed_smart_rank:
            rev_order: list[Any] = [
                col(Connection.smart_rank_score).desc(),
                col(Connection.effective_at).desc().nulls_last(),
                col(Connection.id).desc(),
            ]
        elif use_recent_event_sort:
            rev_order = [
                col(Connection.effective_at).desc().nulls_last(),
                col(Connection.weight).desc(),
                col(Connection.freshness).desc(),
                col(Connection.id).desc(),
            ]
        else:
            rev_order = [
                col(Connection.weight).desc(),
                col(Connection.freshness).desc(),
                col(Connection.effective_at).desc().nulls_last(),
                col(Connection.id).desc(),
            ]

        if can_out and not can_in:
            page_cte = (
                sa_select(
                    col(Connection.id).label("conn_id"),
                    col(Connection.weight).label("weight"),
                    col(Connection.freshness).label("freshness"),
                    col(Connection.effective_at).label("eff_at"),
                    col(Connection.smart_rank_score).label("smart_score"),
                )
                .where(and_(*out_conds))
                .order_by(*rev_order)
                .offset(fetch_offset)
                .limit(fetch_limit)
                .cte("page_conns")
            )
            cp_join_expr: Any = col(Connection.target_id)
        elif can_in and not can_out:
            page_cte = (
                sa_select(
                    col(Connection.id).label("conn_id"),
                    col(Connection.weight).label("weight"),
                    col(Connection.freshness).label("freshness"),
                    col(Connection.effective_at).label("eff_at"),
                    col(Connection.smart_rank_score).label("smart_score"),
                )
                .where(and_(*in_conds))
                .order_by(*rev_order)
                .offset(fetch_offset)
                .limit(fetch_limit)
                .cte("page_conns")
            )
            cp_join_expr = col(Connection.source_id)
        else:
            out_top = (
                sa_select(
                    col(Connection.id).label("conn_id"),
                    col(Connection.weight).label("weight"),
                    col(Connection.freshness).label("freshness"),
                    col(Connection.effective_at).label("eff_at"),
                    col(Connection.smart_rank_score).label("smart_score"),
                )
                .where(and_(*out_conds))
                .order_by(*rev_order)
                .limit(fetch_top_cap)
                .subquery("out_top")
            )
            in_top = (
                sa_select(
                    col(Connection.id).label("conn_id"),
                    col(Connection.weight).label("weight"),
                    col(Connection.freshness).label("freshness"),
                    col(Connection.effective_at).label("eff_at"),
                    col(Connection.smart_rank_score).label("smart_score"),
                )
                .where(and_(*in_conds))
                .order_by(*rev_order)
                .limit(fetch_top_cap)
                .subquery("in_top")
            )
            merged_top = union_all(sa_select(out_top), sa_select(in_top)).subquery(
                "merged_top"
            )
            page_cte = (
                sa_select(
                    merged_top.c.conn_id,
                    merged_top.c.weight,
                    merged_top.c.freshness,
                    merged_top.c.eff_at,
                    merged_top.c.smart_score,
                )
                .order_by(
                    *(
                        [
                            merged_top.c.smart_score.desc(),
                            merged_top.c.eff_at.desc().nulls_last(),
                            merged_top.c.conn_id.desc(),
                        ]
                        if use_precomputed_smart_rank
                        else (
                            [
                                merged_top.c.eff_at.desc().nulls_last(),
                                merged_top.c.weight.desc(),
                                merged_top.c.freshness.desc(),
                                merged_top.c.conn_id.desc(),
                            ]
                            if use_recent_event_sort
                            else [
                                merged_top.c.weight.desc(),
                                merged_top.c.freshness.desc(),
                                merged_top.c.eff_at.desc().nulls_last(),
                                merged_top.c.conn_id.desc(),
                            ]
                        )
                    )
                )
                .offset(fetch_offset)
                .limit(fetch_limit)
                .cte("page_conns")
            )
            cp_join_expr = case(
                (col(Connection.source_id) == entity_id, col(Connection.target_id)),
                else_=col(Connection.source_id),
            )

        hydrated_stmt = (
            sa_select(Connection, Entity)
            .select_from(page_cte)
            .join(Connection, col(Connection.id) == page_cte.c.conn_id)
            .join(Entity, col(Entity.id) == cp_join_expr)
            .order_by(
                *(
                    [
                        page_cte.c.smart_score.desc(),
                        page_cte.c.eff_at.desc().nulls_last(),
                        page_cte.c.conn_id.desc(),
                    ]
                    if use_precomputed_smart_rank
                    else (
                        [
                            page_cte.c.eff_at.desc().nulls_last(),
                            page_cte.c.weight.desc(),
                            page_cte.c.freshness.desc(),
                            page_cte.c.conn_id.desc(),
                        ]
                        if use_recent_event_sort
                        else [
                            page_cte.c.weight.desc(),
                            page_cte.c.freshness.desc(),
                            page_cte.c.eff_at.desc().nulls_last(),
                            page_cte.c.conn_id.desc(),
                        ]
                    )
                )
            )
        )
        page_rows: list[tuple[Connection, Entity]] = [
            (row[0], row[1]) for row in (await session.execute(hydrated_stmt)).all()
        ]

        if fetch_offset == 0 and len(page_rows) < fetch_limit:
            # Short first page => exact total known with ZERO COUNT(*) query!
            total = len(page_rows)
        else:
            count_branches: list[Any] = []
            if can_out:
                count_branches.append(
                    sa_select(col(Connection.id)).where(and_(*out_conds))
                )
            if can_in:
                count_branches.append(
                    sa_select(col(Connection.id)).where(and_(*in_conds))
                )
            if len(count_branches) == 2:
                cnt_src: Any = union_all(*count_branches).subquery()
                total = int(
                    (
                        await session.execute(
                            sa_select(func.count()).select_from(cnt_src)
                        )
                    ).scalar_one()
                )
            else:
                cnt_conds = out_conds if can_out else in_conds
                total = int(
                    (
                        await session.execute(
                            sa_select(func.count())
                            .select_from(Connection)
                            .where(and_(*cnt_conds))
                        )
                    ).scalar_one()
                )
        total_pages = max(1, math.ceil(total / page_size))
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

        if counterpart_type is None:
            count_stmt = (
                sa_select(func.count())
                .select_from(edge_subq)
                .join(Entity, col(Entity.id) == edge_subq.c.cp_id)
                .where(
                    or_(
                        col(Entity.type) != EntityType.publication,
                        col(Entity.media_hidden) == False,
                    )
                )
            )
        elif counterpart_type == EntityType.publication:
            count_stmt = (
                sa_select(func.count())
                .select_from(edge_subq)
                .join(Entity, col(Entity.id) == edge_subq.c.cp_id)
                .where(
                    and_(
                        col(Entity.type) == EntityType.publication,
                        col(Entity.media_hidden) == False,
                    )
                )
            )
        else:
            count_stmt = (
                sa_select(func.count())
                .select_from(edge_subq)
                .join(Entity, col(Entity.id) == edge_subq.c.cp_id)
                .where(col(Entity.type) == counterpart_type)
            )
        total = int((await session.execute(count_stmt)).scalar_one())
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
        if counterpart_type == EntityType.publication:
            id_page_stmt = id_page_stmt.where(
                and_(
                    col(Entity.type) == EntityType.publication,
                    col(Entity.media_hidden) == False,
                )
            )
        elif counterpart_type is not None:
            id_page_stmt = id_page_stmt.where(col(Entity.type) == counterpart_type)
        else:
            id_page_stmt = id_page_stmt.where(
                or_(
                    col(Entity.type) != EntityType.publication,
                    col(Entity.media_hidden) == False,
                )
            )
        id_page_stmt = (
            id_page_stmt.order_by(
                *(
                    [
                        recency_expr.desc().nulls_last(),
                        edge_subq.c.weight.desc(),
                        edge_subq.c.freshness.desc(),
                        col(Entity.name).asc(),
                        edge_subq.c.conn_id.desc(),
                    ]
                    if use_recent_event_sort
                    else [
                        edge_subq.c.weight.desc(),
                        edge_subq.c.freshness.desc(),
                        recency_expr.desc().nulls_last(),
                        col(Entity.name).asc(),
                        edge_subq.c.conn_id.desc(),
                    ]
                )
            )
            .offset(fetch_offset)
            .limit(fetch_limit)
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

        cp_name, cp_desc = resolve_entity_locale(
            cp_ent.name, cp_ent.description, cp_ent.i18n_json, lang
        )
        items.append(
            WeightedConnectionRead(
                id=c.id,
                label=str(getattr(c.label, "value", c.label)),
                description=c.description,
                counterpart_id=cp_ent.id,
                counterpart_name=cp_name,
                counterpart_type=EntityType(cp_type_key),
                counterpart_description=cp_desc,
                counterpart_url=cp_ent.url,
                counterpart_publisher=cp_ent.publisher,
                counterpart_country_code=cp_ent.country_code,
                counterpart_country_name=cp_ent.country_name,
                counterpart_city=cp_ent.city,
                counterpart_occurred_at=cp_ent.occurred_at,
                counterpart_ended_at=cp_ent.ended_at,
                counterpart_published_at=cp_ent.published_at,
                counterpart_source_updated_at=cp_ent.source_updated_at,
                counterpart_is_parent_event=cp_ent.is_parent_event,
                counterpart_parent_event_id=cp_ent.parent_event_id,
                counterpart_event_size=cp_ent.event_size,
                counterpart_event_scope=cp_ent.event_scope,
                counterpart_subevent_count=cp_ent.subevent_count,
                start_time=c.start_time,
                end_time=c.end_time,
                effective_at=score.effective_at,
                freshness=eff_freshness,
                weight=eff_weight,
                is_ongoing=score.is_ongoing,
                sources=merged_sources[:6],
            )
        )

    if entity_type == EntityType.person and counterpart_type == EntityType.event:
        present_parent_ids = {
            x.counterpart_id for x in items if x.counterpart_is_parent_event
        }
        if present_parent_ids:
            items = [
                x
                for x in items
                if not (
                    x.counterpart_parent_event_id is not None
                    and x.counterpart_parent_event_id in present_parent_ids
                )
            ]

    if use_article_grouping:
        raw_count = len(items)
        grouped = group_article_mentions(items)
        folded_dupes = raw_count - len(grouped)
        if total <= fetch_limit:
            total = len(grouped)
        else:
            total = max(len(grouped), total - folded_dupes)
        total_pages = max(1, math.ceil(total / page_size))
        items = grouped[offset : offset + page_size]
    elif use_smart_event_sort:
        ranked = rank_person_events_smart(items, sort_mode="smart")
        items = ranked[offset : offset + page_size]
    elif use_recent_event_sort:
        items = rank_person_events_smart(items, sort_mode="recent")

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
    db_obj.is_fictional = data.is_fictional
    db_obj.is_journalist = data.is_journalist
    # Mark as manual so future automated ingestion refreshes preserve user edits
    db_obj.origin = "manual"

    session.add(db_obj)
    await session.commit()
    await session.refresh(db_obj)
    await enqueue_dirty_work(
        session,
        reason="entity_updated",
        entity_ids=[db_obj.id],
        entity_type=entity_type.value,
    )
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
    if affected_neighbors:
        await enqueue_dirty_work(
            session,
            reason="connection_changed",
            entity_ids=affected_neighbors,
        )
    return {"message": f"{label} and associated connections deleted successfully"}
