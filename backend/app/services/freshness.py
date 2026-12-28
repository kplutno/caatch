"""Connection freshness & weighting policies as a function of two entities and link type.

Each `(ConnectionLabel, counterpart EntityType)` pair defines:
- `base_weight`: relative importance of the link type (e.g., event attendance vs location)
- `half_life_days`: exponential decay half-life for freshness scoring
- `min_freshness`: asymptotic baseline so historical links still contribute > 0
- `unknown_freshness`: score used when neither the link nor the entities carry a timestamp
- `resolve_effective_time(anchor, connection, counterpart, now)`: extracts the link's
  effective reference timestamp (and whether the relationship is currently ongoing)
  from BOTH entities and the connection itself.
"""

import math
import uuid
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime

from sqlalchemy import or_, text
from sqlmodel import col, select
from sqlmodel.ext.asyncio.session import AsyncSession

from app.models.connection import Connection, ConnectionLabel
from app.models.entity import Entity, EntityType

TimestampResolver = Callable[
    [Entity, Connection, Entity, datetime], tuple[datetime | None, bool]
]


@dataclass(frozen=True)
class ConnectionFreshnessPolicy:
    """Per-(label, counterpart_type) freshness decay & weighting configuration."""

    base_weight: float
    half_life_days: float
    min_freshness: float
    unknown_freshness: float
    resolve_effective_time: TimestampResolver


@dataclass(frozen=True)
class ConnectionScore:
    """Evaluated freshness and weight of a single link attached to an anchor entity."""

    freshness: float
    weight: float
    effective_at: datetime | None
    is_ongoing: bool


def _resolve_event_attendance(
    anchor: Entity, conn: Connection, counterpart: Entity, _now: datetime
) -> tuple[datetime | None, bool]:
    """Event attendance freshness is anchored to the event's end/start date (or link time)."""
    effective = (
        counterpart.ended_at
        or counterpart.occurred_at
        or conn.end_time
        or conn.start_time
        or anchor.ended_at
    )
    return effective, False


def _resolve_org_membership(
    anchor: Entity, conn: Connection, counterpart: Entity, now: datetime
) -> tuple[datetime | None, bool]:
    """Active/ongoing memberships score as fully fresh; past ones decay from end time."""
    person_alive = anchor.ended_at is None
    org_active = counterpart.ended_at is None

    if conn.end_time is not None:
        return conn.end_time, False
    if conn.start_time is not None and person_alive and org_active:
        # Membership started and has not ended while both person & org are active
        return now, True
    if not person_alive:
        # Deceased person's membership ended no later than their death (or org dissolution)
        candidates = [
            dt
            for dt in (anchor.ended_at, counterpart.ended_at, conn.start_time)
            if dt is not None
        ]
        return (min(candidates) if candidates else None), False
    if not org_active:
        return counterpart.ended_at, False

    return conn.start_time or counterpart.occurred_at or anchor.occurred_at, False


def _resolve_location_link(
    anchor: Entity, conn: Connection, counterpart: Entity, now: datetime
) -> tuple[datetime | None, bool]:
    """Location links (residence, citizenship, birthplace) decay slowly over time."""
    if conn.end_time is not None:
        return conn.end_time, False
    if conn.start_time is not None and anchor.ended_at is None:
        return now, True
    effective = (
        conn.start_time or anchor.ended_at or counterpart.ended_at or anchor.occurred_at
    )
    return effective, False


def _resolve_default(
    anchor: Entity, conn: Connection, counterpart: Entity, _now: datetime
) -> tuple[datetime | None, bool]:
    effective = (
        conn.end_time
        or conn.start_time
        or counterpart.ended_at
        or counterpart.occurred_at
        or anchor.ended_at
        or anchor.occurred_at
    )
    return effective, False


DEFAULT_POLICY = ConnectionFreshnessPolicy(
    base_weight=1.0,
    half_life_days=365.25 * 10,
    min_freshness=0.15,
    unknown_freshness=0.25,
    resolve_effective_time=_resolve_default,
)

# Registry keyed by (ConnectionLabel, counterpart EntityType).
# Extend here as new entity or connection types are added to Caatch.
FRESHNESS_POLICIES: dict[
    tuple[ConnectionLabel, EntityType], ConnectionFreshnessPolicy
] = {
    (ConnectionLabel.ATTENDED, EntityType.event): ConnectionFreshnessPolicy(
        base_weight=1.5,
        half_life_days=365.25 * 5,
        min_freshness=0.15,
        unknown_freshness=0.25,
        resolve_effective_time=_resolve_event_attendance,
    ),
    (ConnectionLabel.MEMBER_OF, EntityType.organization): ConnectionFreshnessPolicy(
        base_weight=1.25,
        half_life_days=365.25 * 10,
        min_freshness=0.15,
        unknown_freshness=0.30,
        resolve_effective_time=_resolve_org_membership,
    ),
    (ConnectionLabel.LOCATED_IN, EntityType.place): ConnectionFreshnessPolicy(
        base_weight=0.75,
        half_life_days=365.25 * 20,
        min_freshness=0.15,
        unknown_freshness=0.20,
        resolve_effective_time=_resolve_location_link,
    ),
}


def get_policy(
    label: ConnectionLabel | str, counterpart_type: EntityType | str
) -> ConnectionFreshnessPolicy:
    """Look up the freshness/weighting policy for a (label, counterpart_type) pair."""
    try:
        lbl = label if isinstance(label, ConnectionLabel) else ConnectionLabel(label)
        ctype = (
            counterpart_type
            if isinstance(counterpart_type, EntityType)
            else EntityType(counterpart_type)
        )
    except ValueError:
        return DEFAULT_POLICY
    return FRESHNESS_POLICIES.get((lbl, ctype), DEFAULT_POLICY)


def compute_freshness_decay(
    effective_at: datetime | None,
    *,
    now: datetime,
    half_life_days: float,
    min_freshness: float,
    unknown_freshness: float,
) -> float:
    """Compute exponential half-life freshness in [min_freshness, 1.0]."""
    if effective_at is None:
        return unknown_freshness
    eff_naive = effective_at.replace(tzinfo=None)
    now_naive = now.replace(tzinfo=None)
    age_days = max(0.0, (now_naive - eff_naive).total_seconds() / 86400.0)
    decay = math.pow(0.5, age_days / half_life_days)
    return min_freshness + (1.0 - min_freshness) * decay


def evaluate_connection_freshness(
    anchor: Entity,
    conn: Connection,
    counterpart: Entity,
    *,
    now: datetime | None = None,
) -> ConnectionScore:
    """Evaluate freshness [0, 1] and weighted score of `conn` between `anchor` and `counterpart`."""
    ref_now = (now or datetime.now(UTC)).replace(tzinfo=None)
    policy = get_policy(conn.label, counterpart.type)
    effective_at, is_ongoing = policy.resolve_effective_time(
        anchor, conn, counterpart, ref_now
    )
    if is_ongoing:
        freshness = 1.0
    else:
        freshness = compute_freshness_decay(
            effective_at,
            now=ref_now,
            half_life_days=policy.half_life_days,
            min_freshness=policy.min_freshness,
            unknown_freshness=policy.unknown_freshness,
        )
    weight = round(policy.base_weight * freshness, 4)
    return ConnectionScore(
        freshness=round(freshness, 4),
        weight=weight,
        effective_at=effective_at,
        is_ongoing=is_ongoing,
    )


async def recompute_entity_scores(
    session: AsyncSession,
    entity_ids: Sequence[uuid.UUID] | None = None,
    *,
    now: datetime | None = None,
    commit: bool = True,
) -> int:
    """Recompute and persist `connection_count` and `relevance_score` on entities.

    When `entity_ids` is provided, updates only those entities (fast O(deg) path for
    single connection mutations). When None, recomputes all entities in batch.
    """
    ref_now = (now or datetime.now(UTC)).replace(tzinfo=None)

    if entity_ids is not None:
        target_ids = list(dict.fromkeys(entity_ids))
        if not target_ids:
            return 0
        entities = list(
            (
                await session.exec(select(Entity).where(col(Entity.id).in_(target_ids)))
            ).all()
        )
        if not entities:
            return 0
        conns = list(
            (
                await session.exec(
                    select(Connection).where(
                        or_(
                            col(Connection.source_id).in_(target_ids),
                            col(Connection.target_id).in_(target_ids),
                        )
                    )
                )
            ).all()
        )
        counterpart_ids = {
            c.target_id if c.source_id in target_ids else c.source_id for c in conns
        } - set(target_ids)
        counterparts = (
            list(
                (
                    await session.exec(
                        select(Entity).where(col(Entity.id).in_(list(counterpart_ids)))
                    )
                ).all()
            )
            if counterpart_ids
            else []
        )
        entity_map: dict[uuid.UUID, Entity] = {
            e.id: e for e in (*entities, *counterparts)
        }
    else:
        entities = list((await session.exec(select(Entity))).all())
        conns = list((await session.exec(select(Connection))).all())
        entity_map = {e.id: e for e in entities}

    edges_by_entity: dict[uuid.UUID, list[tuple[Connection, Entity]]] = {
        e.id: [] for e in entities
    }
    for conn in conns:
        if conn.source_id in edges_by_entity and conn.target_id in entity_map:
            edges_by_entity[conn.source_id].append((conn, entity_map[conn.target_id]))
        if conn.target_id in edges_by_entity and conn.source_id in entity_map:
            edges_by_entity[conn.target_id].append((conn, entity_map[conn.source_id]))

    scored_rows: list[tuple[uuid.UUID, int, float]] = []
    for ent in entities:
        attached = edges_by_entity.get(ent.id, [])
        cc = len(attached)
        rs = round(
            sum(
                evaluate_connection_freshness(ent, c, cp, now=ref_now).weight
                for c, cp in attached
            ),
            4,
        )
        ent.connection_count = cc
        ent.relevance_score = rs
        scored_rows.append((ent.id, cc, rs))

    dialect_name = session.get_bind().dialect.name
    if dialect_name in {"cockroachdb", "postgresql"} and len(scored_rows) > 20:
        # Set-based UNNEST bulk UPDATE (updates 10k+ entities in a few milliseconds)
        chunk_size = 5000
        for offset in range(0, len(scored_rows), chunk_size):
            batch = scored_rows[offset : offset + chunk_size]
            await session.execute(
                text(
                    """
                    UPDATE entity AS e
                    SET connection_count = u.cc, relevance_score = u.rs
                    FROM unnest(
                        CAST(:ids AS uuid[]),
                        CAST(:ccs AS int4[]),
                        CAST(:scores AS float8[])
                    ) AS u(id, cc, rs)
                    WHERE e.id = u.id
                    """
                ),
                {
                    "ids": [str(r[0]) for r in batch],
                    "ccs": [r[1] for r in batch],
                    "scores": [r[2] for r in batch],
                },
            )
    else:
        for ent in entities:
            session.add(ent)

    if commit:
        await session.commit()
    return len(entities)
