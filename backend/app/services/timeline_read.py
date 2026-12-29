"""Thin SQL-pushed Historical Timeline reader for `GET /api/persons/{person_id}/timeline`.

Pushes all period bucketing (`daily` / `weekly` / `monthly`), top-biggest-events ranking
(`ROW_NUMBER() OVER (PARTITION BY bucket_start ORDER BY importance_score DESC)`), and
keyset infinite-scroll pagination (`bucket_start < :before`) directly into CockroachDB /
PostgreSQL (and SQLite for unit tests) — zero in-memory sorting or CPU compute in backend.
"""

from __future__ import annotations

import json
import uuid
from datetime import date, datetime
from typing import Any

from fastapi import HTTPException
from sqlalchemy import text
from sqlmodel import col, select
from sqlmodel.ext.asyncio.session import AsyncSession

from app.models.entity import Entity, EntityType
from app.models.person import (
    PersonTimelineResponse,
    TimelineBucketRead,
    TimelineEventRead,
    TimelineGranularity,
)
from app.services.db_resilience import run_with_db_retry

_MONTH_NAMES: tuple[str, ...] = (
    "",
    "January",
    "February",
    "March",
    "April",
    "May",
    "June",
    "July",
    "August",
    "September",
    "October",
    "November",
    "December",
)
_SHORT_MONTHS: tuple[str, ...] = (
    "",
    "Jan",
    "Feb",
    "Mar",
    "Apr",
    "May",
    "Jun",
    "Jul",
    "Aug",
    "Sep",
    "Oct",
    "Nov",
    "Dec",
)


def _parse_iso_date(val: Any) -> date:
    if isinstance(val, datetime):
        return val.date()
    if isinstance(val, date):
        return val
    return date.fromisoformat(str(val)[:10])


def _parse_dt(val: Any) -> datetime | None:
    if val is None:
        return None
    if isinstance(val, datetime):
        return val.replace(tzinfo=None)
    raw = str(val).strip()
    if not raw:
        return None
    try:
        return datetime.fromisoformat(raw.replace("Z", "+00:00")).replace(tzinfo=None)
    except ValueError:
        return None


def _format_bucket_label(bucket_start: date, granularity: TimelineGranularity) -> str:
    if granularity == "monthly":
        return f"{_MONTH_NAMES[bucket_start.month]} {bucket_start.year}"
    if granularity == "weekly":
        return f"Week of {_SHORT_MONTHS[bucket_start.month]} {bucket_start.day}, {bucket_start.year}"
    return (
        f"{_SHORT_MONTHS[bucket_start.month]} {bucket_start.day}, {bucket_start.year}"
    )


def _resolve_localized_fields(
    name: str, description: str | None, i18n_json: str | None, lang: str | None
) -> tuple[str, str | None]:
    if not lang or not i18n_json:
        return name, description
    code = lang.strip().lower().split("-", 1)[0]
    if not code:
        return name, description
    try:
        data = json.loads(i18n_json)
    except ValueError:
        return name, description
    if isinstance(data, dict) and isinstance(data.get(code), dict):
        loc = data[code]
        loc_name = str(loc.get("name") or "").strip()
        loc_desc = str(loc.get("description") or "").strip()
        return (loc_name or name), (loc_desc or description)
    return name, description


async def get_person_historical_timeline(
    session: AsyncSession,
    person_id: uuid.UUID,
    *,
    granularity: TimelineGranularity = "monthly",
    major_only: bool = True,
    max_per_bucket: int = 3,
    before: date | None = None,
    limit: int = 12,
    lang: str | None = None,
) -> PersonTimelineResponse:
    """Return cursor-paginated chronological buckets of a person's biggest historical events."""
    dialect_name = session.get_bind().dialect.name
    is_pg = dialect_name in {"cockroachdb", "postgresql"}

    if is_pg:
        trunc_unit = {
            "daily": "day",
            "weekly": "week",
            "monthly": "month",
        }[granularity]
        bucket_expr = f"CAST(date_trunc('{trunc_unit}', event_dt) AS date)"
        pid_param: Any = person_id
        before_param: Any = before
        before_clause = (
            "WHERE bucket_start < CAST(:before_date AS date)"
            if before is not None
            else ""
        )
        major_clause = (
            """
            AND (
                e.is_parent_event = true
                OR e.event_size IN ('major', 'medium')
                OR COALESCE(e.connection_count, 0) >= 2
                OR COALESCE(c.weight, 0.0) >= 0.45
                OR COALESCE(e.occurred_at, c.start_time, c.effective_at) < (CURRENT_TIMESTAMP - INTERVAL '30 days')
            )
            """
            if major_only
            else ""
        )
        pid_where = "c.source_id = CAST(:person_id AS uuid)"
    else:
        if granularity == "daily":
            bucket_expr = "date(event_dt)"
        elif granularity == "weekly":
            # ISO Monday start of week in SQLite
            bucket_expr = "date(event_dt, '-' || ((CAST(strftime('%w', event_dt) AS integer) + 6) % 7) || ' days')"
        else:
            bucket_expr = "strftime('%Y-%m-01', event_dt)"
        pid_param = person_id.hex
        before_param = before.isoformat() if before is not None else None
        before_clause = (
            "WHERE bucket_start < :before_date" if before is not None else ""
        )
        major_clause = (
            """
            AND (
                e.is_parent_event = 1
                OR e.event_size IN ('major', 'medium')
                OR COALESCE(e.connection_count, 0) >= 2
                OR COALESCE(c.weight, 0.0) >= 0.45
                OR COALESCE(e.occurred_at, c.start_time, c.effective_at) < datetime('now', '-30 days')
            )
            """
            if major_only
            else ""
        )
        pid_where = "c.source_id = :person_id"

    sql = f"""
    WITH raw_events AS (
        SELECT
            e.id AS event_id,
            e.name AS event_name,
            e.description AS event_description,
            e.i18n_json AS i18n_json,
            e.occurred_at AS occurred_at,
            e.ended_at AS ended_at,
            e.country_code AS country_code,
            e.country_name AS country_name,
            e.is_parent_event AS is_parent_event,
            e.event_size AS event_size,
            e.event_scope AS event_scope,
            COALESCE(e.subevent_count, 0) AS subevent_count,
            COALESCE(e.connection_count, 0) AS connection_count,
            COALESCE(e.relevance_score, 0.0) AS relevance_score,
            MAX(COALESCE(c.weight, 0.0)) AS weight,
            MIN(COALESCE(e.occurred_at, c.start_time, c.effective_at)) AS event_dt
        FROM connection c
        JOIN entity e ON e.id = c.target_id
        WHERE {pid_where}
          AND c.label = 'ATTENDED'
          AND e.type = 'event'
          AND e.parent_event_id IS NULL
          AND NOT (e.is_parent_event = {"true" if is_pg else "1"} AND COALESCE(e.subevent_count, 0) = 0)
          AND COALESCE(e.occurred_at, c.start_time, c.effective_at) IS NOT NULL
          {major_clause}
        GROUP BY
            e.id, e.name, e.description, e.i18n_json, e.occurred_at, e.ended_at,
            e.country_code, e.country_name, e.is_parent_event, e.event_size,
            e.event_scope, e.subevent_count, e.connection_count, e.relevance_score
    ),
    bucketed AS (
        SELECT
            event_id,
            event_name,
            event_description,
            i18n_json,
            occurred_at,
            ended_at,
            country_code,
            country_name,
            is_parent_event,
            event_size,
            event_scope,
            subevent_count,
            connection_count,
            relevance_score,
            weight,
            event_dt,
            {bucket_expr} AS bucket_start,
            (
                CASE
                    WHEN is_parent_event = {"true" if is_pg else "1"} THEN CAST(1000.0 AS FLOAT) + CAST(subevent_count AS FLOAT) * CAST(10.0 AS FLOAT)
                    WHEN event_size = 'major' THEN CAST(500.0 AS FLOAT)
                    WHEN event_size = 'medium' THEN CAST(200.0 AS FLOAT)
                    ELSE CAST(0.0 AS FLOAT)
                END
                + CAST(relevance_score AS FLOAT) * CAST(10.0 AS FLOAT)
                + CAST(weight AS FLOAT) * CAST(5.0 AS FLOAT)
                + CAST(connection_count AS FLOAT)
            ) AS importance_score
        FROM raw_events
    ),
    all_bucket_stats AS (
        SELECT bucket_start, COUNT(*) AS bucket_event_count
        FROM bucketed
        GROUP BY bucket_start
    ),
    paged_buckets AS (
        SELECT bucket_start, bucket_event_count
        FROM all_bucket_stats
        {before_clause}
        ORDER BY bucket_start DESC
        LIMIT :bucket_limit_plus_one
    ),
    ranked_in_page AS (
        SELECT
            b.*,
            pb.bucket_event_count,
            ROW_NUMBER() OVER (
                PARTITION BY b.bucket_start
                ORDER BY b.importance_score DESC, b.event_dt DESC, b.event_id ASC
            ) AS rn
        FROM bucketed b
        JOIN paged_buckets pb ON pb.bucket_start = b.bucket_start
    )
    SELECT
        r.bucket_start,
        r.bucket_event_count,
        r.event_id,
        r.event_name,
        r.event_description,
        r.i18n_json,
        r.occurred_at,
        r.ended_at,
        r.country_code,
        r.country_name,
        r.is_parent_event,
        r.event_size,
        r.event_scope,
        r.subevent_count,
        r.connection_count,
        r.relevance_score,
        r.weight,
        r.importance_score,
        (SELECT COUNT(*) FROM all_bucket_stats) AS total_buckets
    FROM ranked_in_page r
    WHERE r.rn <= :max_per_bucket
    ORDER BY r.bucket_start DESC, r.rn ASC
    """

    params: dict[str, Any] = {
        "person_id": str(pid_param) if is_pg else pid_param,
        "bucket_limit_plus_one": limit + 1,
        "max_per_bucket": max_per_bucket,
    }
    if before is not None:
        params["before_date"] = before_param

    async def _run_query() -> list[Any]:
        exists = (
            await session.exec(
                select(col(Entity.id)).where(
                    col(Entity.id) == person_id,
                    col(Entity.type) == EntityType.person,
                )
            )
        ).first()
        if exists is None:
            raise HTTPException(status_code=404, detail="Person not found")
        return list((await session.execute(text(sql), params)).all())

    rows = await run_with_db_retry(session, _run_query)

    buckets_by_start: dict[date, TimelineBucketRead] = {}
    ordered_starts: list[date] = []
    total_buckets = 0

    for row in rows:
        b_start = _parse_iso_date(row[0])
        b_count = int(row[1] or 0)
        total_buckets = int(row[18] or 0)
        if b_start not in buckets_by_start:
            ordered_starts.append(b_start)
            buckets_by_start[b_start] = TimelineBucketRead(
                bucket_key=b_start.isoformat(),
                bucket_start=b_start.isoformat(),
                bucket_label=_format_bucket_label(b_start, granularity),
                total_events_in_bucket=b_count,
                events=[],
            )
        raw_id = row[2]
        ev_uuid = raw_id if isinstance(raw_id, uuid.UUID) else uuid.UUID(str(raw_id))
        ev_name, ev_desc = _resolve_localized_fields(
            str(row[3] or ""),
            str(row[4]) if row[4] is not None else None,
            str(row[5]) if row[5] is not None else None,
            lang,
        )
        buckets_by_start[b_start].events.append(
            TimelineEventRead(
                id=ev_uuid,
                name=ev_name,
                description=ev_desc,
                occurred_at=_parse_dt(row[6]),
                ended_at=_parse_dt(row[7]),
                country_code=str(row[8]) if row[8] is not None else None,
                country_name=str(row[9]) if row[9] is not None else None,
                is_parent_event=bool(row[10]),
                event_size=str(row[11]) if row[11] is not None else None,
                event_scope=str(row[12]) if row[12] is not None else None,
                subevent_count=int(row[13] or 0),
                connection_count=int(row[14] or 0),
                relevance_score=round(float(row[15] or 0.0), 3),
                weight=round(float(row[16] or 0.0), 3),
                importance_score=round(float(row[17] or 0.0), 2),
            )
        )

    has_more = len(ordered_starts) > limit
    page_starts = ordered_starts[:limit]
    buckets = [buckets_by_start[s] for s in page_starts]
    next_before = page_starts[-1].isoformat() if (has_more and page_starts) else None

    return PersonTimelineResponse(
        person_id=person_id,
        granularity=granularity,
        buckets=buckets,
        next_before=next_before,
        has_more=has_more,
        total_buckets=total_buckets,
    )
