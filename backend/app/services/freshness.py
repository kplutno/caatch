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

from sqlmodel.ext.asyncio.session import AsyncSession

from app.models.connection import Connection, ConnectionLabel
from app.models.entity import Entity, EntityType

TimestampResolver = Callable[
    [Entity, Connection, Entity, datetime], tuple[datetime | None, bool]
]


@dataclass(frozen=True)
class ConnectionFreshnessPolicy:
    """Per-(source_type, label, target_type) freshness decay & weighting configuration.

    Freshness decays with elapsed hours `x` via the normalized inverse exponential curve:
        raw(x) = (e^shift - 1) / (e^(x / decay_scale_hours + shift) - 1)
    where `x = 0` (today/now) yields 1.0 and decays steeply over `decay_scale_hours`
    (e.g., 24h for events) toward `min_freshness`.
    """

    base_weight: float
    decay_scale_hours: float
    decay_shift: float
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


def _resolve_event_location(
    anchor: Entity, conn: Connection, counterpart: Entity, _now: datetime
) -> tuple[datetime | None, bool]:
    """Event->Place location links are anchored to the event's occurrence window."""
    effective = (
        anchor.ended_at or anchor.occurred_at or conn.end_time or conn.start_time
    )
    return effective, False


def _resolve_structural_place_link(
    anchor: Entity, conn: Connection, counterpart: Entity, _now: datetime
) -> tuple[datetime | None, bool]:
    """Place->Place geographic containment is structural and decays very slowly."""
    effective = (
        conn.end_time
        or conn.start_time
        or anchor.occurred_at
        or counterpart.occurred_at
    )
    return effective, False


def _resolve_publication_mention(
    anchor: Entity, conn: Connection, counterpart: Entity, _now: datetime
) -> tuple[datetime | None, bool]:
    """Publication mentions are anchored to the article's published_at date (separate from event date)."""
    effective = (
        anchor.published_at
        or anchor.occurred_at
        or counterpart.ended_at
        or counterpart.occurred_at
        or conn.start_time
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
    decay_scale_hours=24.0 * 30.0,
    decay_shift=2.0,
    min_freshness=0.05,
    unknown_freshness=0.10,
    resolve_effective_time=_resolve_default,
)

# Registry keyed by (ConnectionLabel, counterpart EntityType) — backward-compatible fallback.
FRESHNESS_POLICIES: dict[
    tuple[ConnectionLabel, EntityType], ConnectionFreshnessPolicy
] = {
    (ConnectionLabel.ATTENDED, EntityType.event): ConnectionFreshnessPolicy(
        base_weight=1.5,
        decay_scale_hours=24.0,
        decay_shift=2.0,
        min_freshness=0.05,
        unknown_freshness=0.08,
        resolve_effective_time=_resolve_event_attendance,
    ),
    (ConnectionLabel.MEMBER_OF, EntityType.organization): ConnectionFreshnessPolicy(
        base_weight=1.25,
        decay_scale_hours=24.0 * 365.0,
        decay_shift=2.0,
        min_freshness=0.08,
        unknown_freshness=0.15,
        resolve_effective_time=_resolve_org_membership,
    ),
    (ConnectionLabel.LOCATED_IN, EntityType.place): ConnectionFreshnessPolicy(
        base_weight=0.75,
        decay_scale_hours=24.0 * 365.0 * 2.0,
        decay_shift=2.0,
        min_freshness=0.08,
        unknown_freshness=0.12,
        resolve_effective_time=_resolve_location_link,
    ),
}

# Fine-grained registry keyed by (source EntityType, ConnectionLabel, target EntityType).
PAIR_WEIGHT_POLICIES: dict[
    tuple[EntityType, ConnectionLabel, EntityType], ConnectionFreshnessPolicy
] = {
    (
        EntityType.person,
        ConnectionLabel.ATTENDED,
        EntityType.event,
    ): FRESHNESS_POLICIES[(ConnectionLabel.ATTENDED, EntityType.event)],
    (
        EntityType.person,
        ConnectionLabel.MEMBER_OF,
        EntityType.organization,
    ): FRESHNESS_POLICIES[(ConnectionLabel.MEMBER_OF, EntityType.organization)],
    (
        EntityType.person,
        ConnectionLabel.LOCATED_IN,
        EntityType.place,
    ): FRESHNESS_POLICIES[(ConnectionLabel.LOCATED_IN, EntityType.place)],
    (
        EntityType.event,
        ConnectionLabel.LOCATED_IN,
        EntityType.place,
    ): ConnectionFreshnessPolicy(
        base_weight=1.0,
        decay_scale_hours=24.0,
        decay_shift=2.0,
        min_freshness=0.05,
        unknown_freshness=0.08,
        resolve_effective_time=_resolve_event_location,
    ),
    (
        EntityType.organization,
        ConnectionLabel.LOCATED_IN,
        EntityType.place,
    ): ConnectionFreshnessPolicy(
        base_weight=0.8,
        decay_scale_hours=24.0 * 365.0 * 2.0,
        decay_shift=2.0,
        min_freshness=0.08,
        unknown_freshness=0.12,
        resolve_effective_time=_resolve_location_link,
    ),
    (
        EntityType.place,
        ConnectionLabel.LOCATED_IN,
        EntityType.place,
    ): ConnectionFreshnessPolicy(
        base_weight=0.5,
        decay_scale_hours=24.0 * 365.0 * 5.0,
        decay_shift=2.0,
        min_freshness=0.15,
        unknown_freshness=0.20,
        resolve_effective_time=_resolve_structural_place_link,
    ),
    (
        EntityType.publication,
        ConnectionLabel.MENTIONS,
        EntityType.event,
    ): ConnectionFreshnessPolicy(
        base_weight=1.1,
        decay_scale_hours=24.0,
        decay_shift=2.0,
        min_freshness=0.05,
        unknown_freshness=0.10,
        resolve_effective_time=_resolve_publication_mention,
    ),
    (
        EntityType.publication,
        ConnectionLabel.MENTIONS,
        EntityType.person,
    ): ConnectionFreshnessPolicy(
        base_weight=0.9,
        decay_scale_hours=24.0,
        decay_shift=2.0,
        min_freshness=0.05,
        unknown_freshness=0.10,
        resolve_effective_time=_resolve_publication_mention,
    ),
    (
        EntityType.publication,
        ConnectionLabel.MENTIONS,
        EntityType.organization,
    ): ConnectionFreshnessPolicy(
        base_weight=0.75,
        decay_scale_hours=24.0,
        decay_shift=2.0,
        min_freshness=0.05,
        unknown_freshness=0.10,
        resolve_effective_time=_resolve_publication_mention,
    ),
    (
        EntityType.publication,
        ConnectionLabel.MENTIONS,
        EntityType.place,
    ): ConnectionFreshnessPolicy(
        base_weight=0.5,
        decay_scale_hours=24.0 * 7.0,
        decay_shift=2.0,
        min_freshness=0.05,
        unknown_freshness=0.10,
        resolve_effective_time=_resolve_publication_mention,
    ),
    (
        EntityType.publication,
        ConnectionLabel.LOCATED_IN,
        EntityType.place,
    ): ConnectionFreshnessPolicy(
        base_weight=0.5,
        decay_scale_hours=24.0 * 7.0,
        decay_shift=2.0,
        min_freshness=0.05,
        unknown_freshness=0.10,
        resolve_effective_time=_resolve_publication_mention,
    ),
}


def get_policy(
    label: ConnectionLabel | str,
    counterpart_type: EntityType | str,
    *,
    anchor_type: EntityType | str | None = None,
) -> ConnectionFreshnessPolicy:
    """Look up the freshness/weighting policy for (anchor_type, label, counterpart_type)."""
    try:
        lbl = label if isinstance(label, ConnectionLabel) else ConnectionLabel(label)
        ctype = (
            counterpart_type
            if isinstance(counterpart_type, EntityType)
            else EntityType(counterpart_type)
        )
        if anchor_type is not None:
            atype = (
                anchor_type
                if isinstance(anchor_type, EntityType)
                else EntityType(anchor_type)
            )
            pair_policy = PAIR_WEIGHT_POLICIES.get((atype, lbl, ctype))
            if pair_policy is not None:
                return pair_policy
    except ValueError:
        return DEFAULT_POLICY
    return FRESHNESS_POLICIES.get((lbl, ctype), DEFAULT_POLICY)


def compute_source_reliability_freshness_scale(
    avg_reliability: float | None,
) -> float:
    """Scale effective freshness in [0.35, 1.0] based on source media reliability.

    High-reliability outlets (e.g. Reuters/AP/PAP at 0.95) preserve ~97% of raw
    freshness; low-reliability tabloids/PR wires (0.35) are discounted to ~58%
    so unverified or low-credibility sources rank lower in both freshness and weight.
    """
    if avg_reliability is None:
        return 1.0
    clamped = max(0.0, min(1.0, avg_reliability))
    return round(0.35 + 0.65 * clamped, 4)


def compute_provenance_multiplier(
    source_count: int,
    *,
    avg_reliability: float | None = None,
    spectrum_buckets: int = 0,
) -> float:
    """Bounded provenance confidence multiplier [0.70, 1.45].

    Combines:
    - Logarithmic source-count boost (`1.0 .. 1.25`)
    - Media factual reliability scaling (`0.70 + 0.55 * avg_reliability`) when rated
    - Cross-spectrum corroboration bonus (`+6%` for 2 buckets, `+12%` for all 3:
      left + center + right agreeing on the same event/connection)
    """
    base = (
        1.0 if source_count <= 0 else min(1.25, 1.0 + 0.08 * math.log1p(source_count))
    )
    reliability_factor = (
        (0.70 + 0.55 * max(0.0, min(1.0, avg_reliability)))
        if avg_reliability is not None
        else 1.0
    )
    corroboration_bonus = (
        1.12 if spectrum_buckets >= 3 else (1.06 if spectrum_buckets == 2 else 1.0)
    )
    return round(
        min(1.45, max(0.70, base * reliability_factor * corroboration_bonus)), 4
    )


def list_weight_policies() -> list[dict[str, object]]:
    """Return a serializable summary of all configured link weighting policies."""
    return [
        {
            "source_type": src_t.value,
            "label": lbl.value,
            "target_type": dst_t.value,
            "base_weight": pol.base_weight,
            "decay_scale_hours": pol.decay_scale_hours,
            "decay_shift": pol.decay_shift,
            "min_freshness": pol.min_freshness,
            "unknown_freshness": pol.unknown_freshness,
        }
        for (src_t, lbl, dst_t), pol in PAIR_WEIGHT_POLICIES.items()
    ]


def compute_freshness_decay(
    effective_at: datetime | None,
    *,
    now: datetime,
    decay_scale_hours: float = 24.0,
    decay_shift: float = 2.0,
    min_freshness: float = 0.05,
    unknown_freshness: float = 0.08,
) -> float:
    """Compute hour-based inverse exponential freshness in [min_freshness, 1.0].

    Uses `(e^shift - 1) / (e^(x / decay_scale_hours + shift) - 1)` where `x` is the
    elapsed hours since `effective_at` (so `x = 0` -> 1.0, `x = 24h` -> ~0.368 for
    shift=2, scale=24h, decaying steeply after a few days to `min_freshness`).
    """
    if effective_at is None:
        return unknown_freshness
    eff_naive = effective_at.replace(tzinfo=None)
    now_naive = now.replace(tzinfo=None)
    age_hours = max(0.0, (now_naive - eff_naive).total_seconds() / 3600.0)
    exponent = min(50.0, (age_hours / max(1e-6, decay_scale_hours)) + decay_shift)
    numerator = math.expm1(decay_shift)
    denominator = math.expm1(exponent)
    decay = (numerator / denominator) if denominator > 0.0 else 1.0
    return min_freshness + (1.0 - min_freshness) * decay


def evaluate_connection_freshness(
    anchor: Entity,
    conn: Connection,
    counterpart: Entity,
    *,
    now: datetime | None = None,
    source_count: int = 0,
    avg_reliability: float | None = None,
    spectrum_buckets: int = 0,
) -> ConnectionScore:
    """Evaluate freshness [0, 1] and weighted score of `conn` between `anchor` and `counterpart`."""
    ref_now = (now or datetime.now(UTC)).replace(tzinfo=None)
    policy = get_policy(conn.label, counterpart.type, anchor_type=anchor.type)
    effective_at, is_ongoing = policy.resolve_effective_time(
        anchor, conn, counterpart, ref_now
    )
    if is_ongoing:
        freshness = 1.0
    else:
        freshness = compute_freshness_decay(
            effective_at,
            now=ref_now,
            decay_scale_hours=policy.decay_scale_hours,
            decay_shift=policy.decay_shift,
            min_freshness=policy.min_freshness,
            unknown_freshness=policy.unknown_freshness,
        )
    effective_reliability = avg_reliability
    if effective_reliability is None:
        if anchor.media_reliability is not None:
            effective_reliability = anchor.media_reliability
        elif counterpart.media_reliability is not None:
            effective_reliability = counterpart.media_reliability

    # Apply source media reliability directly into BOTH freshness and weight
    reliability_freshness_scale = compute_source_reliability_freshness_scale(
        effective_reliability
    )
    adjusted_freshness = round(freshness * reliability_freshness_scale, 4)

    provenance_boost = compute_provenance_multiplier(
        source_count,
        avg_reliability=effective_reliability,
        spectrum_buckets=spectrum_buckets,
    )
    weight = round(policy.base_weight * adjusted_freshness * provenance_boost, 4)
    return ConnectionScore(
        freshness=adjusted_freshness,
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
    """Recompute and persist link weights + entity `connection_count` and `relevance_score`."""
    from app.services.weight_pipeline import run_link_weight_pipeline

    stats = await run_link_weight_pipeline(
        session,
        entity_ids=entity_ids,
        now=now,
        commit=commit,
    )
    return stats.entities_updated
