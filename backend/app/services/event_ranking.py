"""Smart person-event sorting combining freshness, corroboration, directness, and MMR diversity.

Why naive sorts fail on a person's timeline:
- Pure chronological (`occurred_at DESC`) lets single-outlet stubs or minor wire updates
  bury major international events from yesterday.
- Pure raw link weight (`weight DESC`) lets 3-4 duplicate event records about the same
  press conference crowd out everything else the person did that week.

Smart Person-Event Ranking solves both:
1. Utility score U(p, e):
     C(e)      = ln(1 + w) / (ln(1 + w) + 2.0)                  (corroborated impact)
     U_base    = 0.50 * F + 0.35 * C + 0.15 * (F * C)           (recency-impact synergy)
     U(p, e)   = U_base * R(label) * Q(completeness)
   where F is the link's dual-horizon freshness, R(ATTENDED)=1.00 vs R(MENTIONS)=0.85,
   and Q penalizes untitled/undated stubs (0.78 vs 1.00).
2. Greedy MMR (Maximal Marginal Relevance) diversity reranking:
     MMR(e)    = U(p, e) - lambda * max_{s in Selected} sim_title(e, s)   (lambda=0.28)
   only applying overlap penalty between events within 72 hours of each other so distinct
   events on a similar recurring topic months apart are never penalized.
"""

from __future__ import annotations

import math
from datetime import datetime
from typing import Literal

from app.models.connection import ConnectionLabel
from app.models.person import WeightedConnectionRead
from app.services.article_grouping import normalize_article_headline

PersonEventSort = Literal["smart", "recent", "impact"]


def _event_timestamp(item: WeightedConnectionRead) -> datetime | None:
    return (
        item.counterpart_ended_at
        or item.counterpart_occurred_at
        or item.counterpart_published_at
        or item.effective_at
    )


def _title_token_set(title: str | None) -> set[str]:
    norm = normalize_article_headline(title)
    return {w for w in norm.split() if len(w) >= 4}


def compute_person_event_utility(item: WeightedConnectionRead) -> float:
    """Compute bounded [0, 1] person-event utility balancing recency, impact, and directness."""
    freshness = max(0.04, min(1.0, float(item.freshness or 0.04)))
    weight = max(0.0, float(item.weight or 0.0))

    # Saturating corroborated impact in [0, 1)
    log_w = math.log1p(weight)
    corroboration = log_w / (log_w + 2.0)

    # Synergy term rewards stories that are BOTH fresh AND strongly corroborated
    base_utility = (
        0.50 * freshness + 0.35 * corroboration + 0.15 * freshness * corroboration
    )

    # Direct participation outranks incidental press mentions
    label_val = str(getattr(item.label, "value", item.label)).upper()
    directness = 1.0 if label_val == ConnectionLabel.ATTENDED.value else 0.85

    # Context completeness prior penalizes undated or ultra-short stubs
    has_date = _event_timestamp(item) is not None
    clean_len = len((item.counterpart_name or "").strip())
    completeness = 1.0 if (has_date and clean_len >= 18) else 0.78

    return round(base_utility * directness * completeness, 6)


def _near_time_title_similarity(
    toks_a: set[str],
    ts_a: datetime | None,
    toks_b: set[str],
    ts_b: datetime | None,
    *,
    window_hours: float = 72.0,
) -> float:
    if not toks_a or not toks_b:
        return 0.0
    if ts_a is not None and ts_b is not None:
        gap_hours = abs((ts_a - ts_b).total_seconds()) / 3600.0
        if gap_hours > window_hours:
            return 0.0
    inter = len(toks_a & toks_b)
    if inter == 0:
        return 0.0
    union = len(toks_a | toks_b)
    return (inter / union) if union > 0 else 0.0


def rank_person_events_smart(
    events: list[WeightedConnectionRead],
    *,
    sort_mode: PersonEventSort = "smart",
    limit: int | None = None,
    diversity_lambda: float = 0.28,
) -> list[WeightedConnectionRead]:
    """Order a person's events using smart MMR ranking, strict recency, or corroborated impact."""
    if not events:
        return []

    if sort_mode == "recent":
        ordered = sorted(
            events,
            key=lambda e: (
                _event_timestamp(e) or datetime.min,
                compute_person_event_utility(e),
                str(e.id),
            ),
            reverse=True,
        )
        return ordered[:limit] if limit is not None else ordered

    if sort_mode == "impact":
        ordered = sorted(
            events,
            key=lambda e: (
                float(e.weight or 0.0),
                float(e.freshness or 0.0),
                _event_timestamp(e) or datetime.min,
                str(e.id),
            ),
            reverse=True,
        )
        return ordered[:limit] if limit is not None else ordered

    # Default: "smart" — utility score + greedy MMR diversity reranking
    utilities = [compute_person_event_utility(e) for e in events]
    tokens = [_title_token_set(e.counterpart_name) for e in events]
    timestamps = [_event_timestamp(e) for e in events]

    target_count = len(events) if limit is None else min(limit, len(events))
    remaining = list(range(len(events)))
    selected_indices: list[int] = []

    while remaining and len(selected_indices) < target_count:
        best_idx = remaining[0]
        best_mmr = float("-inf")
        for idx in remaining:
            max_sim = 0.0
            for prev_idx in selected_indices:
                sim = _near_time_title_similarity(
                    tokens[idx],
                    timestamps[idx],
                    tokens[prev_idx],
                    timestamps[prev_idx],
                )
                max_sim = max(max_sim, sim)
            mmr = utilities[idx] - diversity_lambda * max_sim
            if mmr > best_mmr or (
                abs(mmr - best_mmr) < 1e-9 and utilities[idx] > utilities[best_idx]
            ):
                best_mmr = mmr
                best_idx = idx

        selected_indices.append(best_idx)
        remaining.remove(best_idx)

    return [events[i] for i in selected_indices]
