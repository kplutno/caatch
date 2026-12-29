"""Parent Event clustering, size/scope classification, and rollup inside `caatch-ingestion`.

Groups related active leaf events (e.g. 10+ developments around a single macro crisis
such as US strikes on Cuba) using our pretrained 384-dim multilingual embeddings into
an umbrella **Parent Event** (`entity.is_parent_event = true`) linked via:
  - `entity.parent_event_id = parent_id` (O(1) read lookup)
  - `Sub-Event —PART_OF→ Parent Event` in `connection` (full graph integrity)
  - `Person —ATTENDED→ Parent Event` rolled up for participating people

Also classifies `event_size` (`minor` / `medium` / `major`) and `event_scope`
(`local` / `national` / `international` / `global`) across active events.
"""

from __future__ import annotations

import json
import math
import re
import unicodedata
import uuid
from collections import Counter, defaultdict
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

import asyncpg
import numpy as np

from caatch_ingestion.ids import connection_uuid

_LEADING_TAG_RE = re.compile(
    r"^(?:\[(?:zdj[eę]cia|wideo|video|live|aktualizacja|relacja|opinia|analiza)\]\s*|"
    r"(?:roundup|analysis|opinion|explainer|pilne|breaking|na\s+[zż]ywo|aktualizacja|update\s*\d*|exclusive|live|watch|direct|en\s+direct|u[zž]ivo)\s*[:.\-–—]\s*)+",
    re.IGNORECASE,
)
_ENGLISH_STOPWORDS = frozenset(
    {
        "the",
        "to",
        "in",
        "on",
        "of",
        "as",
        "for",
        "after",
        "against",
        "over",
        "with",
        "from",
        "by",
        "at",
        "and",
        "or",
        "says",
        "say",
        "vow",
        "vows",
        "condemn",
        "threatens",
        "strikes",
        "strike",
        "attack",
        "attacks",
        "leaders",
        "into",
        "about",
        "new",
        "was",
        "were",
        "are",
        "is",
        "has",
        "have",
        "will",
        "can",
        "cannot",
        "more",
        "his",
        "her",
        "their",
        "who",
        "what",
        "how",
        "why",
    }
)
_NON_ENGLISH_DIACRITIC_RE = re.compile(
    r"[žčćšđłóąćęńśźżüößéèêàçñáíúýěříůőű]", re.IGNORECASE
)
_TRAILING_OUTLET_RE = re.compile(
    r"\s+(?:[|\u2014\u2013]|-(?=\s+[A-ZĄĆĘŁŃÓŚŹŻ]))\s+[^|\u2014\u2013-]{2,42}$"
)
_TRUNCATED_END_RE = re.compile(r"(?:\u2026|\.\.\.)\s*$")
_ASCII_LETTER_RE = re.compile(r"[A-Za-z]")
_NON_ALNUM_RE = re.compile(r"[^a-z0-9]+")

# Coarse macro-region map for detecting multi-continent global reach
_COUNTRY_REGION: dict[str, str] = {
    "US": "NA",
    "CA": "NA",
    "MX": "NA",
    "CU": "LATAM",
    "BR": "LATAM",
    "AR": "LATAM",
    "CO": "LATAM",
    "CL": "LATAM",
    "PE": "LATAM",
    "VE": "LATAM",
    "GB": "EU",
    "FR": "EU",
    "DE": "EU",
    "IT": "EU",
    "ES": "EU",
    "PL": "EU",
    "NL": "EU",
    "BE": "EU",
    "SE": "EU",
    "NO": "EU",
    "FI": "EU",
    "DK": "EU",
    "AT": "EU",
    "CH": "EU",
    "CZ": "EU",
    "SK": "EU",
    "HU": "EU",
    "RO": "EU",
    "BG": "EU",
    "GR": "EU",
    "PT": "EU",
    "IE": "EU",
    "UA": "EU",
    "LT": "EU",
    "LV": "EU",
    "EE": "EU",
    "HR": "EU",
    "RS": "EU",
    "RU": "EURASIA",
    "TR": "MENA",
    "IL": "MENA",
    "IR": "MENA",
    "SA": "MENA",
    "AE": "MENA",
    "QA": "MENA",
    "EG": "MENA",
    "SY": "MENA",
    "LB": "MENA",
    "CN": "ASIA",
    "JP": "ASIA",
    "KR": "ASIA",
    "IN": "ASIA",
    "PK": "ASIA",
    "TW": "ASIA",
    "SG": "ASIA",
    "PH": "ASIA",
    "AU": "OCEANIA",
    "NZ": "OCEANIA",
}


@dataclass(frozen=True)
class ParentEventGroupingStats:
    events_classified: int = 0
    parent_events_upserted: int = 0
    subevents_linked: int = 0
    person_rollups_written: int = 0


def classify_event_size(*, subevent_count: int, mention_count: int) -> str:
    """Classify an event's scale into `major`, `medium`, or `minor`."""
    if subevent_count >= 10 or mention_count >= 35:
        return "major"
    if subevent_count >= 4 or mention_count >= 10:
        return "medium"
    return "minor"


def classify_event_scope(*, country_codes: set[str], cities: set[str]) -> str:
    """Classify an event's geographic reach into `global`, `international`, `national`, or `local`."""
    clean_countries = {c.strip().upper() for c in country_codes if c and c.strip()}
    clean_cities = {c.strip().lower() for c in cities if c and c.strip()}
    regions = {_COUNTRY_REGION[c] for c in clean_countries if c in _COUNTRY_REGION}
    if len(clean_countries) >= 4 or len(regions) >= 3:
        return "global"
    if len(clean_countries) >= 2 or len(regions) >= 2:
        return "international"
    if len(clean_countries) == 1:
        if len(clean_cities) == 1:
            return "local"
        return "national"
    return "local" if clean_cities else "national"


def _is_truncated_title(title: str | None) -> bool:
    raw = (title or "").strip()
    if len(raw) < 20:
        return True
    return bool(_TRUNCATED_END_RE.search(raw))


def _clean_parent_title(raw: str) -> str:
    cleaned = raw.strip().strip('"').strip("'")
    cleaned = _LEADING_TAG_RE.sub("", cleaned).strip()
    stripped = _TRAILING_OUTLET_RE.sub("", cleaned).strip()
    if len(stripped) >= 20:
        cleaned = stripped
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    if len(cleaned) > 120:
        cleaned = cleaned[:117].rsplit(" ", 1)[0].rstrip(",;:-") + "…"
    return cleaned


def _latin_ratio(text: str) -> float:
    letters = [ch for ch in text if ch.isalpha()]
    if not letters:
        return 0.0
    latin = sum(1 for ch in letters if _ASCII_LETTER_RE.match(ch))
    return latin / len(letters)


def _english_score(text: str) -> float:
    """Return a [0.0, 1.0] heuristic score favoring clean English headlines."""
    l_ratio = _latin_ratio(text)
    if l_ratio < 0.85:
        return 0.0
    if _NON_ENGLISH_DIACRITIC_RE.search(text):
        return 0.15
    tokens = re.findall(r"[a-z]+", text.lower())
    if not tokens:
        return 0.0
    hits = sum(1 for t in tokens if t in _ENGLISH_STOPWORDS)
    if hits >= 2:
        return 1.0
    if hits == 1:
        return 0.7
    return 0.35


def select_parent_medoid_title(
    members: Sequence[dict[str, Any]],
    centroid_sims: Sequence[float],
) -> str:
    """Choose the cleanest, most central representative title for a Parent Event."""
    best_title = ""
    best_score = float("-inf")
    for item, c_sim in zip(members, centroid_sims, strict=True):
        raw_name = str(item.get("name") or "").strip()
        if not raw_name:
            continue
        cleaned = _clean_parent_title(raw_name)
        if not cleaned:
            continue
        score = float(c_sim) * 1.8
        # Strongly penalize truncated headlines
        if _is_truncated_title(raw_name):
            score -= 1.2
        # Prefer clean English headlines for multi-country Parent Events when available
        score += 0.65 * _english_score(cleaned)
        # Prefer concise, descriptive headlines (28–90 chars)
        if 28 <= len(cleaned) <= 90:
            score += 0.25
        elif len(cleaned) > 105:
            score -= 0.20
        # Penalize liveblog prefixes in favor of crisp factual summaries
        if re.match(
            r"^(?:uživo|uzivo|direct|en direct|live)\b", raw_name, re.IGNORECASE
        ):
            score -= 0.35
        # Boost higher-coverage headlines
        cc = int(item.get("connection_count") or 0)
        score += min(0.35, math.log1p(max(0, cc)) * 0.08)
        rel = float(item.get("relevance_score") or 0.0)
        score += min(0.20, math.log1p(max(0.0, rel)) * 0.04)
        # Prefer non-quoted headlines
        if raw_name.startswith(('"', "'", "“", "„")):
            score -= 0.20
        if score > best_score:
            best_score = score
            best_title = cleaned
    return best_title or str(members[0].get("name") or "Grouped Event")


def build_parent_description(
    *,
    size: str,
    scope: str,
    subevent_count: int,
    country_count: int,
    top_person_names: Sequence[str],
) -> str:
    """Build a crisp, factual one-sentence summary for a Parent Event."""
    size_word = size.capitalize()
    scope_phrase = f"{scope} event"
    base = f"{size_word} {scope_phrase} grouping {subevent_count} related developments"
    if country_count >= 2:
        base += f" across {country_count} countries"
    names = [n.strip() for n in top_person_names if n and n.strip()][:4]
    if names:
        if len(names) == 1:
            base += f", involving {names[0]}"
        else:
            base += f", involving {', '.join(names[:-1])} and {names[-1]}"
    return base + "."


def cluster_active_events_to_parents(
    events: Sequence[dict[str, Any]],
    vectors: np.ndarray,
    *,
    min_subevents: int = 10,
    similarity_threshold: float = 0.70,
    centroid_merge_threshold: float = 0.75,
    max_time_gap_hours: float = 96.0,
) -> list[list[int]]:
    """Cluster active leaf events into cohesive macro Parent Events (two-pass centroid merge).

    Pass 1: Greedy centroid-anchored clustering (prevents single-linkage snowball chaining).
    Pass 2: Merges sibling clusters whose centroids align strongly (`>= centroid_merge_threshold`)
            and overlap in time, unifying multi-angle coverage of the same macro crisis
            (e.g. military strike + diplomatic reactions + domestic Congress response).
    """
    n = len(events)
    if n < min_subevents or vectors.shape[0] != n:
        return []

    eligible = np.array(
        [not _is_truncated_title(str(e.get("name") or "")) for e in events],
        dtype=bool,
    )
    timestamps: list[datetime | None] = [
        e.get("occurred_at") or e.get("published_at") or e.get("ingested_at")
        for e in events
    ]

    sim_matrix = vectors @ vectors.T
    visited = np.zeros(n, dtype=bool)
    raw_clusters: list[list[int]] = []
    # Seed threshold for pass-1 sub-clusters before pass-2 sibling merge
    seed_min = max(3, min(4, min_subevents))

    for i in range(n):
        if visited[i] or not eligible[i]:
            continue
        ts_i = timestamps[i]
        cands = np.flatnonzero(
            (sim_matrix[i] >= similarity_threshold) & (~visited) & eligible
        )
        if cands.size < seed_min:
            continue

        # Enforce temporal window against seed
        if ts_i is not None:
            in_window = [
                int(j)
                for j in cands.tolist()
                if timestamps[j] is None
                or abs((timestamps[j] - ts_i).total_seconds()) / 3600.0
                <= max_time_gap_hours
            ]
        else:
            in_window = cands.tolist()
        if len(in_window) < seed_min:
            continue

        # Refine membership against normalized cluster centroid
        cent = vectors[in_window].mean(axis=0)
        norm = float(np.linalg.norm(cent))
        if norm <= 0.0:
            continue
        cent = cent / norm
        cent_sims = vectors[in_window] @ cent
        members = [
            in_window[k]
            for k in range(len(in_window))
            if float(cent_sims[k]) >= similarity_threshold - 0.04
        ]
        if len(members) >= seed_min:
            for m in members:
                visited[m] = True
            raw_clusters.append(members)

    if not raw_clusters:
        return []

    # Pass 2: Merge closely related sibling clusters via centroid similarity
    centroids: list[np.ndarray] = []
    cluster_times: list[datetime | None] = []
    for cl in raw_clusters:
        c = vectors[cl].mean(axis=0)
        norm = float(np.linalg.norm(c))
        centroids.append(c / norm if norm > 0.0 else c)
        valid_ts = [timestamps[m] for m in cl if timestamps[m] is not None]
        if valid_ts:
            valid_ts.sort()
            cluster_times.append(valid_ts[len(valid_ts) // 2])
        else:
            cluster_times.append(None)

    # Pass 2: Greedy centroid-anchored merge of sibling clusters (prevents transitive chaining).
    # Sort largest clusters first and only merge cluster B into group A if B's centroid aligns
    # strongly (>= centroid_merge_threshold) with group A's live centroid.
    order_desc = sorted(
        range(len(raw_clusters)), key=lambda idx: len(raw_clusters[idx]), reverse=True
    )
    merged_list: list[list[int]] = []
    merged_centroids: list[np.ndarray] = []
    merged_times: list[datetime | None] = []
    for idx in order_desc:
        cl = raw_clusters[idx]
        c_vec = centroids[idx]
        t_cl = cluster_times[idx]
        best_group = -1
        best_sim = centroid_merge_threshold
        for g_idx, g_cent in enumerate(merged_centroids):
            sim = float(np.dot(c_vec, g_cent))
            if sim < best_sim:
                continue
            tg = merged_times[g_idx]
            if (
                t_cl is not None
                and tg is not None
                and abs((t_cl - tg).total_seconds()) / 3600.0 > max_time_gap_hours
            ):
                continue
            best_sim = sim
            best_group = g_idx
        if best_group >= 0:
            merged_list[best_group].extend(cl)
            uniq = sorted(set(merged_list[best_group]))
            merged_list[best_group] = uniq
            new_c = vectors[uniq].mean(axis=0)
            norm = float(np.linalg.norm(new_c))
            merged_centroids[best_group] = new_c / norm if norm > 0.0 else new_c
        else:
            merged_list.append(sorted(set(cl)))
            merged_centroids.append(c_vec)
            merged_times.append(t_cl)

    # Pass 3: Absorb any remaining unclustered eligible events that align tightly with a
    # merged cluster centroid
    absorb_threshold = min(similarity_threshold, centroid_merge_threshold)
    clustered_indices: set[int] = {m for members in merged_list for m in members}
    if merged_centroids:
        m_cent_mat = np.asarray(merged_centroids, dtype=np.float32)
        for idx in range(n):
            if idx in clustered_indices or not eligible[idx]:
                continue
            sims_to_cl = m_cent_mat @ vectors[idx]
            best_cl = int(np.argmax(sims_to_cl))
            if float(sims_to_cl[best_cl]) < absorb_threshold:
                continue
            t_ev = timestamps[idx]
            t_cl = merged_times[best_cl]
            if (
                t_ev is not None
                and t_cl is not None
                and abs((t_ev - t_cl).total_seconds()) / 3600.0 > max_time_gap_hours
            ):
                continue
            merged_list[best_cl].append(idx)
            clustered_indices.add(idx)

    # Filter to clusters meeting min_subevents & prune any drift outlier below cohesion floor
    cohesion_floor = absorb_threshold - 0.04
    final_clusters: list[list[int]] = []
    for members in merged_list:
        uniq = sorted(set(members))
        if len(uniq) < min_subevents:
            continue
        cent = vectors[uniq].mean(axis=0)
        norm = float(np.linalg.norm(cent))
        if norm > 0.0:
            cent = cent / norm
            sims = vectors[uniq] @ cent
            pruned = [
                uniq[k] for k in range(len(uniq)) if float(sims[k]) >= cohesion_floor
            ]
        else:
            pruned = uniq
        if len(pruned) >= min_subevents:
            final_clusters.append(pruned)

    final_clusters.sort(key=len, reverse=True)
    return final_clusters


def _deterministic_parent_id(title: str, ref_time: datetime) -> uuid.UUID:
    day_bucket = ref_time.replace(tzinfo=None).toordinal() // 3
    folded = "".join(
        ch
        for ch in unicodedata.normalize("NFKD", title.lower())
        if not unicodedata.combining(ch)
    )
    slug = _NON_ALNUM_RE.sub("_", folded).strip("_")[:48] or "event"
    return uuid.uuid5(uuid.NAMESPACE_URL, f"caatch:parent_event:{day_bucket}:{slug}")


async def group_parent_events_sql(
    conn: asyncpg.Connection,
    *,
    event_vector_version: str,
    lookback_hours: float = 120.0,
    min_parent_subevents: int = 10,
    max_active_events: int = 3000,
) -> tuple[ParentEventGroupingStats, set[uuid.UUID], set[uuid.UUID]]:
    """Classify active event size/scope and materialize Parent Events in CockroachDB."""
    has_parent_cols = bool(
        await conn.fetchval(
            "SELECT COUNT(*) = 5 FROM information_schema.columns "
            "WHERE table_name = 'entity' AND column_name IN "
            "('is_parent_event', 'parent_event_id', 'event_size', 'event_scope', 'subevent_count')"
        )
    )
    if not has_parent_cols:
        return ParentEventGroupingStats(), set(), set()

    now = datetime.now(UTC).replace(tzinfo=None)
    cutoff = now - timedelta(hours=lookback_hours)

    # 1. Load active leaf events with pretrained vectors
    leaf_rows = await conn.fetch(
        """
        SELECT
            e.id, e.name, e.description, e.country_code, e.country_name, e.city,
            e.occurred_at, e.ended_at, e.published_at, e.ingested_at,
            e.connection_count, e.relevance_score, e.parent_event_id,
            ev.vector_json
        FROM entity e
        JOIN entity_vector ev
          ON ev.entity_id = e.id AND ev.vector_version = $1
        WHERE e.type = 'event'
          AND e.is_parent_event = false
          AND COALESCE(e.occurred_at, e.published_at, e.ingested_at) >= $2
        ORDER BY e.relevance_score DESC, e.occurred_at DESC NULLS LAST
        LIMIT $3
        """,
        event_vector_version,
        cutoff,
        max_active_events,
    )
    if not leaf_rows:
        return ParentEventGroupingStats(), set(), set()

    events_data: list[dict[str, Any]] = []
    vec_list: list[list[float]] = []
    for r in leaf_rows:
        try:
            parsed = json.loads(r["vector_json"])
            if not isinstance(parsed, list) or not parsed:
                continue
            events_data.append(dict(r))
            vec_list.append([float(x) for x in parsed])
        except (TypeError, ValueError):
            continue

    if not events_data:
        return ParentEventGroupingStats(), set(), set()

    ev_ids = [e["id"] for e in events_data]

    # 2. Fetch mention counts & linked people for active leaf events in 2 fast indexed queries
    mention_counts: dict[uuid.UUID, int] = {}
    for off in range(0, len(ev_ids), 1000):
        for r in await conn.fetch(
            """
            SELECT target_id, count(*) AS cnt
            FROM connection
            WHERE target_id = ANY($1::uuid[]) AND source_type = 'publication'
            GROUP BY target_id
            """,
            ev_ids[off : off + 1000],
        ):
            mention_counts[r["target_id"]] = int(r["cnt"])

    event_people: dict[uuid.UUID, list[tuple[uuid.UUID, str, float, float]]] = (
        defaultdict(list)
    )
    for off in range(0, len(ev_ids), 1000):
        for r in await conn.fetch(
            """
            SELECT c.target_id AS event_id, c.source_id AS person_id,
                   p.name AS person_name, c.weight, c.freshness
            FROM connection c
            JOIN entity p ON p.id = c.source_id
            WHERE c.target_id = ANY($1::uuid[])
              AND c.source_type = 'person'
              AND c.label = 'ATTENDED'
              AND p.is_journalist = false
            """,
            ev_ids[off : off + 1000],
        ):
            event_people[r["event_id"]].append(
                (
                    r["person_id"],
                    str(r["person_name"]),
                    float(r["weight"] or 0.0),
                    float(r["freshness"] or 0.0),
                )
            )

    # 3. Classify event_size & event_scope for all active leaf events
    size_upd_ids: list[uuid.UUID] = []
    size_upd_vals: list[str] = []
    scope_upd_vals: list[str] = []
    for ev in events_data:
        eid = ev["id"]
        mcnt = mention_counts.get(eid, 0)
        sz = classify_event_size(subevent_count=0, mention_count=mcnt)
        sc = classify_event_scope(
            country_codes={ev["country_code"]} if ev.get("country_code") else set(),
            cities={ev["city"]} if ev.get("city") else set(),
        )
        size_upd_ids.append(eid)
        size_upd_vals.append(sz)
        scope_upd_vals.append(sc)

    for off in range(0, len(size_upd_ids), 500):
        sl = slice(off, off + 500)
        await conn.execute(
            """
            UPDATE entity AS e
            SET event_size = u.sz, event_scope = u.sc
            FROM unnest($1::uuid[], $2::text[], $3::text[]) AS u(id, sz, sc)
            WHERE e.id = u.id
            """,
            size_upd_ids[sl],
            size_upd_vals[sl],
            scope_upd_vals[sl],
        )

    # 4. Load existing active Parent Events so incremental runs grow them instead of duplicating
    existing_parents = await conn.fetch(
        """
        SELECT e.id, e.name, ev.vector_json
        FROM entity e
        LEFT JOIN entity_vector ev
          ON ev.entity_id = e.id AND ev.vector_version = $1
        WHERE e.type = 'event'
          AND e.is_parent_event = true
          AND COALESCE(e.ended_at, e.occurred_at, e.ingested_at) >= $2
        """,
        event_vector_version,
        cutoff - timedelta(hours=24),
    )
    existing_parent_vecs: dict[uuid.UUID, np.ndarray] = {}
    for pr in existing_parents:
        if pr["vector_json"]:
            try:
                arr = np.asarray(json.loads(pr["vector_json"]), dtype=np.float32)
                if arr.size > 0:
                    existing_parent_vecs[pr["id"]] = arr
            except (TypeError, ValueError):
                continue

    # 5. Cluster active leaf events into cohesive macro Parent Events
    # Ensure consistent vector dim across matrix
    target_dim = len(vec_list[0])
    filtered_events: list[dict[str, Any]] = []
    filtered_vecs: list[list[float]] = []
    for ev, v in zip(events_data, vec_list, strict=True):
        if len(v) == target_dim:
            filtered_events.append(ev)
            filtered_vecs.append(v)

    vec_mat = np.asarray(filtered_vecs, dtype=np.float32)
    clusters = cluster_active_events_to_parents(
        filtered_events,
        vec_mat,
        min_subevents=min_parent_subevents,
    )

    touched_parents: set[uuid.UUID] = set()
    touched_people: set[uuid.UUID] = set()
    total_subevents_linked = 0
    total_person_rollups = 0
    claimed_existing_parents: set[uuid.UUID] = set()

    for member_idxs in clusters:
        members = [filtered_events[idx] for idx in member_idxs]
        cl_vecs = vec_mat[member_idxs]
        centroid = cl_vecs.mean(axis=0)
        c_norm = float(np.linalg.norm(centroid))
        if c_norm > 0.0:
            centroid = centroid / c_norm
        cent_sims = (cl_vecs @ centroid).tolist()

        # Check if an existing active Parent Event already owns >=2 members or aligns strongly
        parent_votes = Counter(
            m["parent_event_id"]
            for m in members
            if m.get("parent_event_id") is not None
            and m["parent_event_id"] not in claimed_existing_parents
        )
        parent_id: uuid.UUID | None = None
        if parent_votes:
            top_pid, top_cnt = parent_votes.most_common(1)[0]
            if top_cnt >= 2:
                parent_id = top_pid
        if parent_id is None and existing_parent_vecs:
            best_ep_sim = 0.72
            for ep_id, ep_vec in existing_parent_vecs.items():
                if ep_id in claimed_existing_parents or ep_vec.shape != centroid.shape:
                    continue
                s_val = float(centroid @ ep_vec)
                if s_val >= best_ep_sim:
                    best_ep_sim = s_val
                    parent_id = ep_id

        title = select_parent_medoid_title(members, cent_sims)
        times = [
            m["occurred_at"] or m["published_at"] or m["ingested_at"]
            for m in members
            if (m["occurred_at"] or m["published_at"] or m["ingested_at"]) is not None
        ]
        earliest = min(times) if times else now
        latest = max(times) if times else earliest
        latest = max(latest, earliest)

        if parent_id is None:
            parent_id = _deterministic_parent_id(title, earliest)
        claimed_existing_parents.add(parent_id)

        # Compute scope, size, modal country, and top participating people
        countries = {
            str(m["country_code"]).upper() for m in members if m.get("country_code")
        }
        cities = {str(m["city"]) for m in members if m.get("city")}
        total_mentions = sum(mention_counts.get(m["id"], 0) for m in members)
        p_size = classify_event_size(
            subevent_count=len(members), mention_count=total_mentions
        )
        p_scope = classify_event_scope(country_codes=countries, cities=cities)

        country_counts = Counter(
            (str(m["country_code"]).upper(), m.get("country_name"))
            for m in members
            if m.get("country_code")
        )
        modal_cc, modal_cn = (
            country_counts.most_common(1)[0][0] if country_counts else (None, None)
        )

        # Aggregate participating people across all sub-events
        person_stats: dict[uuid.UUID, dict[str, Any]] = {}
        for m in members:
            for pid, pname, pw, pf in event_people.get(m["id"], ()):
                entry = person_stats.setdefault(
                    pid,
                    {"name": pname, "count": 0, "weight_sum": 0.0, "max_fresh": 0.0},
                )
                entry["count"] += 1
                entry["weight_sum"] += pw
                entry["max_fresh"] = max(entry["max_fresh"], pf)

        ranked_people = sorted(
            person_stats.items(),
            key=lambda kv: (kv[1]["count"], kv[1]["weight_sum"]),
            reverse=True,
        )
        top_person_names = [kv[1]["name"] for kv in ranked_people[:4]]
        description = build_parent_description(
            size=p_size,
            scope=p_scope,
            subevent_count=len(members),
            country_count=len(countries),
            top_person_names=top_person_names,
        )

        max_sub_rel = max(float(m.get("relevance_score") or 0.0) for m in members)
        parent_rel = round(max_sub_rel * 1.15 + math.log1p(len(members)) * 4.5, 4)

        # Upsert the Parent Event row
        await conn.execute(
            """
            INSERT INTO entity (
                id, type, name, description, country_code, country_name,
                occurred_at, ended_at, ingested_at, origin,
                connection_count, relevance_score,
                is_parent_event, parent_event_id, event_size, event_scope, subevent_count
            )
            VALUES (
                $1, 'event', $2, $3, $4, $5,
                $6, $7, $8, 'ingested',
                $9, $10,
                true, NULL, $11, $12, $13
            )
            ON CONFLICT (id) DO UPDATE SET
                name = CASE WHEN entity.origin = 'manual' THEN entity.name ELSE EXCLUDED.name END,
                description = CASE WHEN entity.origin = 'manual' THEN entity.description ELSE EXCLUDED.description END,
                country_code = COALESCE(EXCLUDED.country_code, entity.country_code),
                country_name = COALESCE(EXCLUDED.country_name, entity.country_name),
                occurred_at = LEAST(COALESCE(entity.occurred_at, EXCLUDED.occurred_at), EXCLUDED.occurred_at),
                ended_at = GREATEST(COALESCE(entity.ended_at, EXCLUDED.ended_at), EXCLUDED.ended_at),
                connection_count = GREATEST(entity.connection_count, EXCLUDED.connection_count),
                relevance_score = GREATEST(entity.relevance_score, EXCLUDED.relevance_score),
                is_parent_event = true,
                event_size = EXCLUDED.event_size,
                event_scope = EXCLUDED.event_scope,
                subevent_count = EXCLUDED.subevent_count
            """,
            parent_id,
            title,
            description,
            modal_cc,
            modal_cn,
            earliest,
            latest,
            now,
            len(members) + total_mentions,
            parent_rel,
            p_size,
            p_scope,
            len(members),
        )

        # Store Parent Event centroid vector for future incremental matching
        cent_rounded = [round(float(x), 5) for x in centroid.tolist()]
        await conn.execute(
            """
            INSERT INTO entity_vector
                (entity_id, vector_dim, vector_json, norm, feature_count, vector_version, updated_at)
            VALUES ($1, $2, $3, 1.0, $4, $5, $6)
            ON CONFLICT (entity_id) DO UPDATE SET
                vector_dim = EXCLUDED.vector_dim,
                vector_json = EXCLUDED.vector_json,
                norm = 1.0,
                feature_count = EXCLUDED.feature_count,
                vector_version = EXCLUDED.vector_version,
                updated_at = EXCLUDED.updated_at
            """,
            parent_id,
            len(cent_rounded),
            json.dumps(cent_rounded),
            len(members),
            event_vector_version,
            now,
        )

        # Link all child sub-events -> Parent Event (parent_event_id + PART_OF connection)
        child_ids = [m["id"] for m in members]
        await conn.execute(
            "UPDATE entity SET parent_event_id = $1 WHERE id = ANY($2::uuid[])",
            parent_id,
            child_ids,
        )
        part_of_cids = [
            uuid.UUID(connection_uuid(str(cid), str(parent_id), "PART_OF", None, None))
            for cid in child_ids
        ]
        part_of_effs = [
            m["occurred_at"] or m["published_at"] or earliest for m in members
        ]
        await conn.execute(
            """
            INSERT INTO connection
                (id, source_id, target_id, source_type, target_type, effective_at,
                 label, description, origin, freshness, weight, smart_rank_score, weight_updated_at)
            SELECT u.cid, u.src, $4::uuid, 'event', 'event', u.eff,
                   'PART_OF', 'Grouped into parent event', 'ingested', 1.0, 1.0, 0.0, $5::timestamp
            FROM unnest($1::uuid[], $2::uuid[], $3::timestamp[]) AS u(cid, src, eff)
            ON CONFLICT (id) DO NOTHING
            """,
            part_of_cids,
            child_ids,
            part_of_effs,
            parent_id,
            now,
        )
        total_subevents_linked += len(child_ids)

        # Roll up Person —ATTENDED→ Parent Event for people appearing in >=2 sub-events (or top 5)
        rollup_people = [
            (pid, info)
            for idx_p, (pid, info) in enumerate(ranked_people)
            if info["count"] >= 2 or idx_p < 5
        ]
        if rollup_people:
            p_cids = [
                uuid.UUID(
                    connection_uuid(str(pid), str(parent_id), "ATTENDED", None, None)
                )
                for pid, _ in rollup_people
            ]
            p_src_ids = [pid for pid, _ in rollup_people]
            p_weights = [
                round(
                    min(
                        25.0,
                        info["weight_sum"] * 0.65 + math.log1p(info["count"]) * 1.5,
                    ),
                    4,
                )
                for _, info in rollup_people
            ]
            p_fresh = [
                round(max(0.5, info["max_fresh"]), 4) for _, info in rollup_people
            ]
            p_descrs = [
                f"Involved in {info['count']} related sub-events"
                for _, info in rollup_people
            ]
            await conn.execute(
                """
                INSERT INTO connection
                    (id, source_id, target_id, source_type, target_type, effective_at,
                     label, description, origin, freshness, weight, smart_rank_score, weight_updated_at)
                SELECT u.cid, u.pid, $6::uuid, 'person', 'event', $7::timestamp,
                       'ATTENDED', u.descr, 'ingested', u.fr, u.wt, 0.0, $8::timestamp
                FROM unnest(
                    $1::uuid[], $2::uuid[], $3::float8[], $4::float8[], $5::text[]
                ) AS u(cid, pid, wt, fr, descr)
                ON CONFLICT (id) DO UPDATE SET
                    weight = GREATEST(connection.weight, EXCLUDED.weight),
                    freshness = GREATEST(connection.freshness, EXCLUDED.freshness),
                    effective_at = GREATEST(COALESCE(connection.effective_at, EXCLUDED.effective_at), EXCLUDED.effective_at),
                    description = EXCLUDED.description,
                    weight_updated_at = EXCLUDED.weight_updated_at
                """,
                p_cids,
                p_src_ids,
                p_weights,
                p_fresh,
                p_descrs,
                parent_id,
                latest,
                now,
            )
            total_person_rollups += len(rollup_people)
            touched_people.update(p_src_ids)

        touched_parents.add(parent_id)

    stats = ParentEventGroupingStats(
        events_classified=len(size_upd_ids),
        parent_events_upserted=len(touched_parents),
        subevents_linked=total_subevents_linked,
        person_rollups_written=total_person_rollups,
    )
    return stats, touched_parents, touched_people
