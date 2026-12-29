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

    Supports both:
    - Dual-horizon (multi-scale) exponential mixture when `secondary_scale_hours` is set:
          decay(x) = fast_weight * exp(-x / decay_scale_hours)
                     + (1 - fast_weight) * exp(-x / secondary_scale_hours)
      so breaking news (<24h) ranks first while major stories from the last 3–7 days
      stay prominent instead of falling off a 48-hour cliff.
    - Single-scale shifted inverse exponential decay for slow structural edges
      (memberships, places) when `secondary_scale_hours` is None.
    """

    base_weight: float
    decay_scale_hours: float
    decay_shift: float
    min_freshness: float
    unknown_freshness: float
    resolve_effective_time: TimestampResolver
    secondary_scale_hours: float | None = None
    fast_weight: float = 0.58
    ongoing_freshness: float = 1.0


# Neutral reliability prior for unrated domains so unknown blogs never outscore
# verified mainstream newsrooms (e.g. Reuters 0.96, BBC 0.90, TVN24 0.83).
DEFAULT_UNRATED_RELIABILITY: float = 0.62
POST_MORTEM_EVENT_GRACE_DAYS: int = 30
POST_MORTEM_WEIGHT_DAMPENER: float = 0.25
POST_MORTEM_FRESHNESS_DAMPENER: float = 0.45
FICTIONAL_RELEVANCE_DAMPENER: float = 0.35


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
        decay_scale_hours=18.0,
        secondary_scale_hours=168.0,
        fast_weight=0.58,
        decay_shift=2.0,
        min_freshness=0.04,
        unknown_freshness=0.08,
        resolve_effective_time=_resolve_event_attendance,
    ),
    (ConnectionLabel.MEMBER_OF, EntityType.organization): ConnectionFreshnessPolicy(
        base_weight=0.65,
        decay_scale_hours=24.0 * 365.0,
        decay_shift=2.0,
        min_freshness=0.06,
        unknown_freshness=0.12,
        ongoing_freshness=0.42,
        resolve_effective_time=_resolve_org_membership,
    ),
    (ConnectionLabel.LOCATED_IN, EntityType.place): ConnectionFreshnessPolicy(
        base_weight=0.50,
        decay_scale_hours=24.0 * 365.0 * 2.0,
        decay_shift=2.0,
        min_freshness=0.06,
        unknown_freshness=0.10,
        ongoing_freshness=0.35,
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
        EntityType.person,
        ConnectionLabel.AUTHORED,
        EntityType.publication,
    ): ConnectionFreshnessPolicy(
        base_weight=0.0,
        decay_scale_hours=18.0,
        secondary_scale_hours=168.0,
        fast_weight=0.58,
        decay_shift=2.0,
        min_freshness=0.04,
        unknown_freshness=0.08,
        resolve_effective_time=_resolve_publication_mention,
    ),
    (
        EntityType.event,
        ConnectionLabel.LOCATED_IN,
        EntityType.place,
    ): ConnectionFreshnessPolicy(
        base_weight=0.85,
        decay_scale_hours=18.0,
        secondary_scale_hours=168.0,
        fast_weight=0.58,
        decay_shift=2.0,
        min_freshness=0.04,
        unknown_freshness=0.08,
        resolve_effective_time=_resolve_event_location,
    ),
    (
        EntityType.organization,
        ConnectionLabel.LOCATED_IN,
        EntityType.place,
    ): ConnectionFreshnessPolicy(
        base_weight=0.55,
        decay_scale_hours=24.0 * 365.0 * 2.0,
        decay_shift=2.0,
        min_freshness=0.06,
        unknown_freshness=0.10,
        ongoing_freshness=0.35,
        resolve_effective_time=_resolve_location_link,
    ),
    (
        EntityType.place,
        ConnectionLabel.LOCATED_IN,
        EntityType.place,
    ): ConnectionFreshnessPolicy(
        base_weight=0.40,
        decay_scale_hours=24.0 * 365.0 * 5.0,
        decay_shift=2.0,
        min_freshness=0.12,
        unknown_freshness=0.16,
        resolve_effective_time=_resolve_structural_place_link,
    ),
    (
        EntityType.publication,
        ConnectionLabel.MENTIONS,
        EntityType.event,
    ): ConnectionFreshnessPolicy(
        base_weight=1.1,
        decay_scale_hours=18.0,
        secondary_scale_hours=168.0,
        fast_weight=0.58,
        decay_shift=2.0,
        min_freshness=0.04,
        unknown_freshness=0.08,
        resolve_effective_time=_resolve_publication_mention,
    ),
    (
        EntityType.publication,
        ConnectionLabel.MENTIONS,
        EntityType.person,
    ): ConnectionFreshnessPolicy(
        base_weight=0.9,
        decay_scale_hours=18.0,
        secondary_scale_hours=168.0,
        fast_weight=0.58,
        decay_shift=2.0,
        min_freshness=0.04,
        unknown_freshness=0.08,
        resolve_effective_time=_resolve_publication_mention,
    ),
    (
        EntityType.publication,
        ConnectionLabel.MENTIONS,
        EntityType.organization,
    ): ConnectionFreshnessPolicy(
        base_weight=0.75,
        decay_scale_hours=18.0,
        secondary_scale_hours=168.0,
        fast_weight=0.58,
        decay_shift=2.0,
        min_freshness=0.04,
        unknown_freshness=0.08,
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
        min_freshness=0.04,
        unknown_freshness=0.08,
        resolve_effective_time=_resolve_publication_mention,
    ),
    (
        EntityType.publication,
        ConnectionLabel.LOCATED_IN,
        EntityType.place,
    ): ConnectionFreshnessPolicy(
        base_weight=0.45,
        decay_scale_hours=24.0 * 7.0,
        decay_shift=2.0,
        min_freshness=0.04,
        unknown_freshness=0.08,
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
    *,
    apply_neutral_prior: bool = False,
) -> float:
    """Scale effective freshness in [0.45, 1.0] based on source media reliability.

    Uses `min(1.0, 0.45 + 0.60 * reliability)`:
    - High-reliability wires (0.92–0.96, Reuters/AP/PAP/Tagesschau) preserve `1.00`
    - Mainstream press (0.84, TVN24/RMF24/El País) preserve `0.954`
    - Unrated domains (`None` -> neutral prior `0.62`) get `0.822` (never outranking
      verified newsrooms, while adding unrated sources still strictly increases weight)
    - Low-reliability tabloids/PR wires (0.35) are discounted to `0.660`
    """
    if avg_reliability is None:
        if not apply_neutral_prior:
            return 1.0
        clamped = DEFAULT_UNRATED_RELIABILITY
    else:
        clamped = max(0.0, min(1.0, avg_reliability))
    return round(min(1.0, 0.45 + 0.60 * clamped), 4)


def compute_provenance_multiplier(
    source_count: int,
    *,
    avg_reliability: float | None = None,
    spectrum_buckets: int = 0,
    distinct_outlets: int | None = None,
    distinct_countries: int = 0,
    apply_neutral_prior: bool = False,
) -> float:
    """Bounded provenance confidence multiplier [0.65, 1.65].

    Combines:
    - Logarithmic independent-outlet diversity boost (`1.0 .. 1.30`, preferring
      `distinct_outlets` when available so syndicated reprints from one domain
      cannot inflate importance)
    - Media factual reliability scaling (`0.58 + 0.67 * rel`, neutral prior 0.62 -> 1.00)
    - Cross-spectrum corroboration bonus (`+6%` for 2 poles, `+12%` for all 3:
      left + center + right agreeing on the same event/connection)
    - Cross-country reach bonus (`+8%` when reported across 2+ countries)
    """
    effective_sources = (
        distinct_outlets if distinct_outlets is not None else source_count
    )
    base = (
        1.0
        if effective_sources <= 0
        else min(1.30, 1.0 + 0.12 * math.log1p(effective_sources))
    )
    eff_rel = (
        max(0.0, min(1.0, avg_reliability))
        if avg_reliability is not None
        else (DEFAULT_UNRATED_RELIABILITY if apply_neutral_prior else None)
    )
    reliability_factor = (0.58 + 0.67 * eff_rel) if eff_rel is not None else 1.0
    corroboration_bonus = (
        1.12 if spectrum_buckets >= 3 else (1.06 if spectrum_buckets == 2 else 1.0)
    )
    country_bonus = 1.08 if distinct_countries >= 2 else 1.0
    return round(
        min(
            1.65,
            max(0.65, base * reliability_factor * corroboration_bonus * country_bonus),
        ),
        4,
    )


def compute_entity_relevance_score(
    *,
    event_weight_sum: float,
    mention_weight_sum: float,
    structural_weight_sum: float,
    weight_24h: float = 0.0,
    weight_14d: float = 0.0,
    is_fictional: bool = False,
) -> float:
    """Compute a balanced, category-saturated entity relevance score with burst velocity.

    1. Sub-linear saturation on `ATTENDED` events prevents 100:1 syndication runaway
       while preserving clear ordering among active leaders.
    2. `MENTIONS` are discounted when an entity already has `ATTENDED` events to
       eliminate double-counting the same news article, while keeping publication-only
       entities properly ranked.
    3. Structural edges (`MEMBER_OF`, `LOCATED_IN`) saturate smoothly below `3.0` so
       committee memberships never outrank active news coverage.
    4. Short-vs-long (24h vs 14d daily baseline) trending velocity multiplier `[1.0, 1.45]`
       lifts entities breaking into the news today.
    5. Fictional entities receive a gentle prior (`0.35x`) in default public-affairs ranking.
    """
    ev_pos = max(0.0, event_weight_sum)
    men_pos = max(0.0, mention_weight_sum)
    str_pos = max(0.0, structural_weight_sum)

    event_score = 18.0 * math.log1p(ev_pos / 10.0) if ev_pos > 0.0 else 0.0
    mention_factor = 0.35 if ev_pos > 0.0 else 0.85
    mention_score = (
        mention_factor * 12.0 * math.log1p(men_pos / 10.0) if men_pos > 0.0 else 0.0
    )
    structural_score = 3.0 * (str_pos / (str_pos + 4.0)) if str_pos > 0.0 else 0.0

    raw_score = event_score + mention_score + structural_score

    if weight_24h > 0.0 and raw_score > 0.0:
        baseline_daily = max(0.0, weight_14d - weight_24h) / 13.0
        velocity = weight_24h / (baseline_daily + 1.5)
        trend_mult = min(1.45, 1.0 + 0.16 * math.log1p(velocity))
        raw_score *= trend_mult

    if is_fictional:
        raw_score *= FICTIONAL_RELEVANCE_DAMPENER

    return round(raw_score, 4)


def list_weight_policies() -> list[dict[str, object]]:
    """Return a serializable summary of all configured link weighting policies."""
    return [
        {
            "source_type": src_t.value,
            "label": lbl.value,
            "target_type": dst_t.value,
            "base_weight": pol.base_weight,
            "decay_scale_hours": pol.decay_scale_hours,
            "secondary_scale_hours": pol.secondary_scale_hours,
            "fast_weight": pol.fast_weight,
            "decay_shift": pol.decay_shift,
            "min_freshness": pol.min_freshness,
            "unknown_freshness": pol.unknown_freshness,
            "ongoing_freshness": pol.ongoing_freshness,
        }
        for (src_t, lbl, dst_t), pol in PAIR_WEIGHT_POLICIES.items()
    ]


def compute_freshness_decay(
    effective_at: datetime | None,
    *,
    now: datetime,
    decay_scale_hours: float = 18.0,
    secondary_scale_hours: float | None = None,
    fast_weight: float = 0.58,
    decay_shift: float = 2.0,
    min_freshness: float = 0.04,
    unknown_freshness: float = 0.08,
) -> float:
    """Compute hour-based freshness in [min_freshness, 1.0].

    When `secondary_scale_hours` is provided, evaluates a dual-horizon exponential
    mixture (`fast_weight * exp(-x / tau_fast) + (1 - fast_weight) * exp(-x / tau_slow)`)
    so breaking stories (<24h) lead while weekly stories (3–7 days) decay gracefully.
    Otherwise uses the normalized shifted inverse exponential curve.
    """
    if effective_at is None:
        return unknown_freshness
    eff_naive = effective_at.replace(tzinfo=None)
    now_naive = now.replace(tzinfo=None)
    age_hours = max(0.0, (now_naive - eff_naive).total_seconds() / 3600.0)

    if secondary_scale_hours is not None and secondary_scale_hours > 0.0:
        w_fast = max(0.0, min(1.0, fast_weight))
        fast_term = math.exp(-min(50.0, age_hours / max(1e-6, decay_scale_hours)))
        slow_term = math.exp(-min(50.0, age_hours / max(1e-6, secondary_scale_hours)))
        decay = w_fast * fast_term + (1.0 - w_fast) * slow_term
    else:
        exponent = min(50.0, (age_hours / max(1e-6, decay_scale_hours)) + decay_shift)
        numerator = math.expm1(decay_shift)
        denominator = math.expm1(exponent)
        decay = (numerator / denominator) if denominator > 0.0 else 1.0

    return min_freshness + (1.0 - min_freshness) * decay


def _is_post_mortem_event_link(
    anchor: Entity,
    conn: Connection,
    counterpart: Entity,
    effective_at: datetime | None,
) -> bool:
    """Return True if a deceased person is linked to an event occurring >30d after their death."""
    if effective_at is None:
        return False
    lbl = (
        conn.label
        if isinstance(conn.label, ConnectionLabel)
        else ConnectionLabel(conn.label)
    )
    if lbl != ConnectionLabel.ATTENDED:
        return False
    person_ent: Entity | None = None
    if anchor.type == EntityType.person and counterpart.type == EntityType.event:
        person_ent = anchor
    elif counterpart.type == EntityType.person and anchor.type == EntityType.event:
        person_ent = counterpart
    if person_ent is None or person_ent.ended_at is None:
        return False
    death_dt = person_ent.ended_at.replace(tzinfo=None)
    eff_dt = effective_at.replace(tzinfo=None)
    return (eff_dt - death_dt).days > POST_MORTEM_EVENT_GRACE_DAYS


def evaluate_connection_freshness(
    anchor: Entity,
    conn: Connection,
    counterpart: Entity,
    *,
    now: datetime | None = None,
    source_count: int = 0,
    avg_reliability: float | None = None,
    spectrum_buckets: int = 0,
    distinct_outlets: int | None = None,
    distinct_countries: int = 0,
) -> ConnectionScore:
    """Evaluate freshness [0, 1] and weighted score of `conn` between `anchor` and `counterpart`."""
    ref_now = (now or datetime.now(UTC)).replace(tzinfo=None)
    policy = get_policy(conn.label, counterpart.type, anchor_type=anchor.type)
    effective_at, is_ongoing = policy.resolve_effective_time(
        anchor, conn, counterpart, ref_now
    )
    if is_ongoing:
        freshness = policy.ongoing_freshness
    else:
        freshness = compute_freshness_decay(
            effective_at,
            now=ref_now,
            decay_scale_hours=policy.decay_scale_hours,
            secondary_scale_hours=policy.secondary_scale_hours,
            fast_weight=policy.fast_weight,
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

    # Apply neutral reliability prior uniformly on all news/publication edges so
    # unknown/unverified items never outrank rated newsrooms AND adding sources
    # always increases weight monotonically.
    apply_neutral_prior = (
        policy.secondary_scale_hours is not None
        or anchor.type == EntityType.publication
        or counterpart.type == EntityType.publication
    )

    reliability_freshness_scale = compute_source_reliability_freshness_scale(
        effective_reliability,
        apply_neutral_prior=apply_neutral_prior,
    )
    adjusted_freshness = round(freshness * reliability_freshness_scale, 4)

    provenance_boost = compute_provenance_multiplier(
        source_count,
        avg_reliability=effective_reliability,
        spectrum_buckets=spectrum_buckets,
        distinct_outlets=distinct_outlets,
        distinct_countries=distinct_countries,
        apply_neutral_prior=apply_neutral_prior,
    )
    # Journalists linked to articles/publications (via AUTHORED or MENTIONS) are tracked
    # for attribution and source classification, and are never counted in link weights.
    lbl_val = str(getattr(conn.label, "value", conn.label))
    involves_publication = (
        anchor.type == EntityType.publication
        or counterpart.type == EntityType.publication
    )
    involves_journalist = bool(anchor.is_journalist or counterpart.is_journalist)
    if lbl_val == ConnectionLabel.AUTHORED.value or (
        involves_publication and involves_journalist
    ):
        return ConnectionScore(
            freshness=adjusted_freshness,
            weight=0.0,
            effective_at=effective_at,
            is_ongoing=is_ongoing,
        )

    weight = policy.base_weight * adjusted_freshness * provenance_boost

    # Dampen post-mortem historical references (e.g. a deceased leader mentioned in 2026 news)
    if _is_post_mortem_event_link(anchor, conn, counterpart, effective_at):
        adjusted_freshness = round(
            adjusted_freshness * POST_MORTEM_FRESHNESS_DAMPENER, 4
        )
        weight *= POST_MORTEM_WEIGHT_DAMPENER

    return ConnectionScore(
        freshness=adjusted_freshness,
        weight=round(weight, 4),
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
