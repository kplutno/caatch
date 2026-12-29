"""Offline/nearline precomputation engine running inside `caatch-pipelines` workers.

Moves ALL heavy batch computation off `caatch-backend` HTTP pods:
1. Drains `dirty_work_queue` written asynchronously by interactive API/admin mutations.
2. Applies `media_outlet` reliability/leaning ratings in bulk SQL when outlets change.
3. Computes 384-dim pretrained multilingual Transformer embeddings
   (`sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2` via ONNX Runtime)
   and groups active publications onto matching `±72h` Events across languages
   (freezing historical events).
4. Pre-groups identical/syndicated cross-page articles into `event_mention_projection`.
5. Precomputes Smart MMR person-event ranking (`connection.smart_rank_score`) and
   materializes `person_feed_projection` (`top_events_json` + `connection_breakdown_json`)
   so `GET /api/persons`, `GET /api/persons/{id}/connections`, and
   `GET /api/events/{id}/publications` execute in <5ms with ZERO runtime compute and ZERO cache.
"""

from __future__ import annotations

import asyncio
import hashlib
import json
import math
import random
import re
import time
import traceback
import unicodedata
import uuid
from collections import defaultdict
from collections.abc import Sequence
from dataclasses import asdict, dataclass
from datetime import UTC, datetime, timedelta
from typing import Any
from urllib.parse import parse_qsl, urlencode, urlparse, urlunparse

import asyncpg
import numpy as np

from caatch_pipelines.embeddings import (
    DEFAULT_EMBEDDING_DIM,
    EmbeddingProvider,
    format_embedding_text,
    get_default_embedder,
)
from caatch_pipelines.ids import connection_uuid
from caatch_pipelines.logging_utils import (
    emit_pipeline_run_log,
    emit_pipeline_stage_log,
    pipeline_log_context,
    pipeline_logger,
)
from caatch_pipelines.parent_events import group_parent_events_sql
from caatch_pipelines.reference_data import load_geo_scopes_map
from caatch_pipelines.storyline_i18n import is_likely_english
from caatch_pipelines.storyline_llm import StorylineLLMConfig

PUB_VECTOR_DIM = DEFAULT_EMBEDDING_DIM

_LATIN_TRANSLIT = str.maketrans(
    {
        "ł": "l",
        "Ł": "L",
        "ß": "ss",
        "ø": "o",
        "Ø": "O",
        "æ": "ae",
        "Æ": "AE",
        "œ": "oe",
        "Œ": "OE",
        "đ": "d",
        "Đ": "D",
    }
)
_WORD_RE = re.compile(r"[a-z0-9]{3,}")
_TRACKING_PARAM_PREFIXES = ("utm_", "fbclid", "gclid", "mc_", "ocid", "smid", "ref")
_LEADING_WIRE_TAG_RE = re.compile(
    r"^(?:\[(?:zdj[eę]cia|wideo|video|live|aktualizacja|relacja|opinia|analiza)\]\s*|"
    r"(?:pilne|breaking|na\s+[zż]ywo|aktualizacja|update\s*\d*|exclusive|live|watch)\s*[:\-–—]\s*)+",
    re.IGNORECASE,
)
_TRAILING_OUTLET_RE = re.compile(
    r"\s+(?:[|\u2014\u2013]|-(?=\s+[A-ZĄĆĘŁŃÓŚŹŻ]))\s+[^|\u2014\u2013-]{2,42}$"
)
_STOPWORDS = frozenset(
    {
        "the",
        "and",
        "for",
        "with",
        "from",
        "that",
        "this",
        "into",
        "over",
        "after",
        "about",
        "will",
        "have",
        "has",
        "are",
        "was",
        "were",
        "not",
        "but",
        "news",
        "report",
        "says",
        "said",
        "oraz",
        "przez",
        "dla",
        "pod",
        "nad",
        "jest",
        "bedzie",
        "ktory",
        "ktora",
        "jako",
        "tylko",
        "tego",
        "und",
        "der",
        "die",
        "das",
        "von",
        "mit",
        "auf",
        "fur",
        "aus",
        "den",
        "des",
        "les",
        "pour",
        "avec",
        "dans",
        "sur",
        "par",
        "une",
        "est",
        "del",
        "las",
        "los",
        "por",
        "con",
        "una",
        "para",
        "che",
        "per",
        "della",
    }
)


@dataclass(frozen=True)
class PrecomputeStats:
    queue_items_drained: int = 0
    media_ratings_applied: int = 0
    publications_embedded: int = 0
    events_embedded: int = 0
    event_links_created: int = 0
    events_classified: int = 0
    parent_events_upserted: int = 0
    subevents_grouped: int = 0
    event_projections_written: int = 0
    person_projections_written: int = 0
    smart_ranks_updated: int = 0
    feed_scope_rows_written: int = 0
    duration_ms: float = 0.0


def _default_feed_scope_countries() -> dict[str, tuple[str, ...] | None]:
    scopes = load_geo_scopes_map()
    return {
        "WORLD": None,
        "EUROPE": scopes.get("EUROPE", ()),
        "US": scopes.get("US", ("US",)),
        "POLAND": scopes.get("POLAND", ("PL",)),
    }


FEED_SCOPE_COUNTRIES: dict[str, tuple[str, ...] | None] = (
    _default_feed_scope_countries()
)


def _fold_text(raw: str | None) -> str:
    if not raw:
        return ""
    trans = raw.translate(_LATIN_TRANSLIT)
    decomposed = unicodedata.normalize("NFKD", trans)
    return "".join(ch for ch in decomposed if not unicodedata.combining(ch)).lower()


def _canonicalize_url(url: str | None) -> str | None:
    if not url:
        return None
    raw = url.strip()
    if not raw:
        return None
    try:
        parsed = urlparse(raw)
    except ValueError:
        return raw.lower()
    host = (parsed.netloc or "").lower().strip()
    for prefix in ("www.", "m.", "mobile.", "amp."):
        host = host.removeprefix(prefix)
    path = re.sub(r"/+$", "", parsed.path or "")
    kept = [
        (k, v)
        for k, v in parse_qsl(parsed.query, keep_blank_values=False)
        if not any(k.lower().startswith(p) for p in _TRACKING_PARAM_PREFIXES)
    ]
    kept.sort()
    return urlunparse(("", host, path, "", urlencode(kept), "")).lstrip("/")


def _normalize_headline(title: str | None) -> str:
    if not title:
        return ""
    cleaned = _LEADING_WIRE_TAG_RE.sub("", title.strip())
    stripped = _TRAILING_OUTLET_RE.sub("", cleaned)
    if len(stripped) >= 18:
        cleaned = stripped
    folded = re.sub(r"[^a-z0-9\s]", " ", _fold_text(cleaned))
    return re.sub(r"\s+", " ", folded).strip()


def _extract_blocking_tokens(title: str | None) -> set[str]:
    return {
        w
        for w in _WORD_RE.findall(_fold_text(title))
        if len(w) >= 4 and w not in _STOPWORDS
    }


def _emit_ecs_pipeline_log(
    pipeline_name: str,
    *,
    stats: dict[str, Any],
    status: str = "succeeded",
    run_id: str | None = None,
    error_type: str | None = None,
    error_message: str | None = None,
    error_traceback: str | None = None,
) -> None:
    """Emit a non-blocking ECS-compatible JSON log line for Kibana dashboards."""
    emit_pipeline_run_log(
        pipeline_name,
        run_id=run_id,
        stats=stats,
        status=status,
        error_type=error_type,
        error_message=error_message,
        error_traceback=error_traceback,
    )


async def start_pipeline_run_sql(
    conn: asyncpg.Connection, pipeline_name: str
) -> uuid.UUID | None:
    """Insert a `running` audit row into `pipeline_run` when the table exists."""
    has_tbl = bool(
        await conn.fetchval(
            "SELECT COUNT(*) = 1 FROM information_schema.tables WHERE table_name = 'pipeline_run'"
        )
    )
    if not has_tbl:
        return None
    rid = uuid.uuid4()
    now = datetime.now(UTC).replace(tzinfo=None)
    await conn.execute(
        """
        INSERT INTO pipeline_run (id, pipeline_name, status, started_at)
        VALUES ($1, $2, 'running', $3)
        """,
        rid,
        pipeline_name,
        now,
    )
    return rid


async def finish_pipeline_run_sql(
    conn: asyncpg.Connection,
    run_id: uuid.UUID | None,
    *,
    pipeline_name: str,
    status: str,
    duration_ms: float,
    summary: dict[str, Any] | None = None,
    error_type: str | None = None,
    error_message: str | None = None,
    error_traceback: str | None = None,
) -> None:
    """Update `pipeline_run` status/summary/traceback and emit matching ECS telemetry."""
    if run_id is not None:
        now = datetime.now(UTC).replace(tzinfo=None)
        has_tb = bool(
            await conn.fetchval(
                "SELECT COUNT(*) = 1 FROM information_schema.columns "
                "WHERE table_name = 'pipeline_run' AND column_name = 'error_traceback'"
            )
        )
        summary_str = json.dumps(summary, default=str)[:8000] if summary else None
        if has_tb:
            await conn.execute(
                """
                UPDATE pipeline_run
                SET status = $2, finished_at = $3, duration_ms = $4,
                    summary_json = $5, error_message = $6, error_traceback = $7
                WHERE id = $1
                """,
                run_id,
                status,
                now,
                round(duration_ms, 2),
                summary_str,
                error_message[:2000] if error_message else None,
                error_traceback[-8000:] if error_traceback else None,
            )
        else:
            await conn.execute(
                """
                UPDATE pipeline_run
                SET status = $2, finished_at = $3, duration_ms = $4,
                    summary_json = $5, error_message = $6
                WHERE id = $1
                """,
                run_id,
                status,
                now,
                round(duration_ms, 2),
                summary_str,
                error_message[:2000] if error_message else None,
            )
    _emit_ecs_pipeline_log(
        pipeline_name,
        stats={**(summary or {}), "duration_ms": round(duration_ms, 2)},
        status=status,
        run_id=str(run_id) if run_id else None,
        error_type=error_type,
        error_message=error_message,
        error_traceback=error_traceback,
    )


def build_pretrained_embedding(
    *,
    title: str | None,
    description: str | None = None,
    country_code: str | None = None,
    embedder: EmbeddingProvider | None = None,
) -> tuple[list[float], int]:
    """Compute a pretrained multilingual embedding using the active exchangeable provider."""
    text = format_embedding_text(
        title=title, description=description, country_code=country_code
    )
    enc = embedder or get_default_embedder()
    vec = enc.embed_one(text)
    token_estimate = max(1, len(text.split()))
    return vec, token_estimate


def _lexical_wire_vec(title: str | None, dim: int = 128) -> list[float]:
    """Compact lexical vector used only for same-language wire-copy headline dedup."""
    words = [w for w in _WORD_RE.findall(_fold_text(title)) if w not in _STOPWORDS]
    vec = [0.0] * dim
    for w in words:
        feats = [f"w:{w}"]
        if len(w) >= 4:
            feats.append(f"p4:{w[:4]}")
        for feat in feats:
            digest = hashlib.blake2b(feat.encode("utf-8"), digest_size=8).digest()
            bucket = int.from_bytes(digest[:4], "little") % dim
            sign = 1.0 if (digest[4] & 1) == 0 else -1.0
            vec[bucket] += sign
    norm = math.sqrt(sum(x * x for x in vec))
    if norm > 0.0:
        return [round(x / norm, 5) for x in vec]
    return vec


def _cosine(a: Sequence[float], b: Sequence[float]) -> float:
    if len(a) != len(b):
        return 0.0
    dot = sum(x * y for x, y in zip(a, b, strict=True))
    return max(0.0, min(1.0, dot))


def _pub_event_score(
    *,
    cos_sim: float,
    pub_entities: set[uuid.UUID],
    event_entities: set[uuid.UUID],
    pub_time: datetime | None,
    event_time: datetime | None,
    max_time_gap_hours: float = 96.0,
) -> float:
    """Combine pretrained semantic cosine, entity overlap, and temporal proximity."""
    if pub_time is not None and event_time is not None:
        gap_h = (
            abs(
                (
                    pub_time.replace(tzinfo=None) - event_time.replace(tzinfo=None)
                ).total_seconds()
            )
            / 3600.0
        )
        if gap_h > max_time_gap_hours:
            return 0.0
        time_sim = math.exp(-gap_h / 36.0)
    else:
        gap_h = 0.0
        time_sim = 0.5

    clamped_cos = max(0.0, min(1.0, float(cos_sim)))
    shared = (
        pub_entities & event_entities if (pub_entities and event_entities) else set()
    )
    if shared:
        if clamped_cos < 0.48:
            return 0.0
        union = len(pub_entities | event_entities)
        ent_sim = (len(shared) / union) if union > 0 else 0.0
        return round(0.60 * clamped_cos + 0.25 * ent_sim + 0.15 * time_sim, 4)

    # Pure cross-lingual semantic match (no shared entity links yet): require high precision
    if clamped_cos < 0.72 or gap_h > 72.0:
        return 0.0
    return round(0.85 * clamped_cos + 0.15 * time_sim, 4)


def _compute_person_event_utility(row: dict[str, Any]) -> float:
    freshness = max(0.04, min(1.0, float(row.get("freshness") or 0.04)))
    weight = max(0.0, float(row.get("weight") or 0.0))
    log_w = math.log1p(weight)
    corroboration = log_w / (log_w + 2.0)
    base = 0.50 * freshness + 0.35 * corroboration + 0.15 * freshness * corroboration
    directness = 1.0 if str(row.get("label") or "").upper() == "ATTENDED" else 0.85
    has_date = (
        row.get("counterpart_ended_at")
        or row.get("counterpart_occurred_at")
        or row.get("effective_at")
    ) is not None
    clean_len = len(str(row.get("counterpart_name") or "").strip())
    completeness = 1.0 if (has_date and clean_len >= 18) else 0.78
    return round(base * directness * completeness, 6)


def _rank_events_mmr(
    events: list[dict[str, Any]], *, diversity_lambda: float = 0.28
) -> list[tuple[dict[str, Any], float]]:
    """Return `[(event_dict, mmr_rank_score), ...]` ordered by Smart MMR diversity."""
    if not events:
        return []
    utilities = [_compute_person_event_utility(e) for e in events]
    tokens = [
        {
            w
            for w in _normalize_headline(e.get("counterpart_name")).split()
            if len(w) >= 4
        }
        for e in events
    ]
    timestamps = [
        e.get("counterpart_ended_at")
        or e.get("counterpart_occurred_at")
        or e.get("effective_at")
        for e in events
    ]

    remaining = list(range(len(events)))
    selected: list[int] = []
    ranked_scores: list[tuple[dict[str, Any], float]] = []

    while remaining:
        best_idx = remaining[0]
        best_mmr = float("-inf")
        for idx in remaining:
            max_sim = 0.0
            toks_a = tokens[idx]
            ts_a = timestamps[idx]
            if toks_a:
                for prev_idx in selected:
                    toks_b = tokens[prev_idx]
                    if not toks_b:
                        continue
                    ts_b = timestamps[prev_idx]
                    if (
                        ts_a is not None
                        and ts_b is not None
                        and abs((ts_a - ts_b).total_seconds()) / 3600.0 > 72.0
                    ):
                        continue
                    inter = len(toks_a & toks_b)
                    if inter > 0:
                        sim = inter / len(toks_a | toks_b)
                        max_sim = max(max_sim, sim)
            mmr = utilities[idx] - diversity_lambda * max_sim
            if mmr > best_mmr or (
                abs(mmr - best_mmr) < 1e-9 and utilities[idx] > utilities[best_idx]
            ):
                best_mmr = mmr
                best_idx = idx
        selected.append(best_idx)
        remaining.remove(best_idx)
        # Guarantee strict monotonic order matching MMR selection for SQL `ORDER BY smart_rank_score DESC`
        order_score = round(
            max(0.0001, 10.0 - 0.01 * len(selected) + 0.001 * utilities[best_idx]), 6
        )
        ranked_scores.append((events[best_idx], order_score))

    return ranked_scores


def _iso(dt: datetime | None) -> str | None:
    return dt.replace(tzinfo=None).isoformat() if dt is not None else None


def _group_event_mention_rows(
    rows: list[dict[str, Any]],
    *,
    max_time_gap_hours: float = 48.0,
) -> list[dict[str, Any]]:
    """Fold identical/syndicated cross-page articles into canonical mention payloads."""
    if not rows:
        return []
    n = len(rows)
    parent = list(range(n))

    def _find(x: int) -> int:
        while parent[x] != x:
            parent[x] = parent[parent[x]]
            x = parent[x]
        return x

    def _union(a: int, b: int) -> None:
        ra, rb = _find(a), _find(b)
        if ra != rb:
            parent[rb] = ra

    by_url: dict[str, int] = {}
    by_title: dict[str, int] = {}
    by_token: dict[str, list[int]] = defaultdict(list)
    norm_titles: list[str] = []
    tok_sets: list[set[str]] = []
    timestamps: list[datetime | None] = []
    lex_vecs: dict[int, list[float]] = {}

    for idx, r in enumerate(rows):
        curl = _canonicalize_url(r.get("counterpart_url"))
        nt = _normalize_headline(r.get("counterpart_name"))
        toks = {w for w in _WORD_RE.findall(nt) if w not in _STOPWORDS}
        ts = (
            r.get("counterpart_published_at")
            or r.get("counterpart_occurred_at")
            or r.get("effective_at")
        )
        norm_titles.append(nt)
        tok_sets.append(toks)
        timestamps.append(ts)

        if curl:
            if curl in by_url:
                _union(by_url[curl], idx)
            else:
                by_url[curl] = idx
        if len(nt) >= 18:
            if nt in by_title:
                prev_ts = timestamps[by_title[nt]]
                if (
                    ts is None
                    or prev_ts is None
                    or abs((ts - prev_ts).total_seconds()) / 3600.0
                    <= max_time_gap_hours * 2
                ):
                    _union(by_title[nt], idx)
            else:
                by_title[nt] = idx
        for t in toks:
            if len(by_token[t]) < 80:
                by_token[t].append(idx)

    def _lex_vec(i: int) -> list[float]:
        if i not in lex_vecs:
            lex_vecs[i] = _lexical_wire_vec(norm_titles[i])
        return lex_vecs[i]

    for idx in range(n):
        toks_a = tok_sets[idx]
        if len(toks_a) < 4:
            continue
        hits: dict[int, int] = defaultdict(int)
        for t in toks_a:
            for other in by_token.get(t, ()):
                if other > idx:
                    hits[other] += 1
        ts_a = timestamps[idx]
        for other, shared in hits.items():
            if _find(idx) == _find(other) or shared < 3:
                continue
            toks_b = tok_sets[other]
            if len(toks_b) < 4:
                continue
            ts_b = timestamps[other]
            if (
                ts_a is not None
                and ts_b is not None
                and abs((ts_a - ts_b).total_seconds()) / 3600.0 > max_time_gap_hours
            ):
                continue
            if (
                shared / len(toks_a | toks_b) >= 0.72
                and _cosine(_lex_vec(idx), _lex_vec(other)) >= 0.80
            ):
                _union(idx, other)

    groups: dict[int, list[int]] = defaultdict(list)
    for idx in range(n):
        groups[_find(idx)].append(idx)

    def _pub_label(r: dict[str, Any]) -> str:
        if r.get("counterpart_publisher"):
            return str(r["counterpart_publisher"]).strip()
        u = r.get("counterpart_url")
        if u:
            host = (urlparse(str(u)).netloc or "").lower()
            for p in ("www.", "m.", "amp."):
                host = host.removeprefix(p)
            if host:
                return host
        return "Source"

    def _canon_key(r: dict[str, Any]) -> tuple[float, float, int]:
        ts = (
            r.get("counterpart_published_at")
            or r.get("counterpart_occurred_at")
            or r.get("effective_at")
        )
        return (
            round(float(r.get("weight") or 0.0), 4),
            -ts.timestamp() if ts is not None else float("-inf"),
            len(str(r.get("counterpart_name") or "")),
        )

    out: list[tuple[int, dict[str, Any]]] = []
    for idxs in groups.values():
        members = [rows[i] for i in idxs]
        canonical = max(members, key=_canon_key)
        c_url = _canonicalize_url(canonical.get("counterpart_url")) or ""
        seen_keys = {(_pub_label(canonical).lower(), c_url)}
        also_on: list[dict[str, Any]] = []
        for m in members:
            if m["counterpart_id"] == canonical["counterpart_id"]:
                continue
            m_url = m.get("counterpart_url")
            m_pub = _pub_label(m)
            key = (m_pub.lower(), _canonicalize_url(m_url) or "")
            if key not in seen_keys:
                seen_keys.add(key)
                m_ts = (
                    m.get("counterpart_published_at")
                    or m.get("counterpart_occurred_at")
                    or m.get("effective_at")
                )
                also_on.append(
                    {
                        "publication_id": str(m["counterpart_id"]),
                        "title": str(m["counterpart_name"]),
                        "publisher": m_pub,
                        "url": m_url,
                        "published_at": _iso(m_ts),
                    }
                )
        also_on.sort(key=lambda c: (c["publisher"].lower(), c["title"].lower()))
        payload = _serialize_connection_row(canonical)
        payload["also_published_on"] = also_on
        payload["article_copies_count"] = 1 + len(also_on)
        out.append((min(idxs), payload))

    out.sort(key=lambda pair: pair[0])
    return [item for _, item in out]


def _serialize_connection_row(r: dict[str, Any]) -> dict[str, Any]:
    return {
        "id": str(r["id"]),
        "label": str(r["label"]),
        "description": r.get("description"),
        "counterpart_id": str(r["counterpart_id"]),
        "counterpart_name": str(r["counterpart_name"]),
        "counterpart_type": str(r["counterpart_type"]),
        "counterpart_description": r.get("counterpart_description"),
        "counterpart_url": r.get("counterpart_url"),
        "counterpart_publisher": r.get("counterpart_publisher"),
        "counterpart_country_code": r.get("counterpart_country_code"),
        "counterpart_country_name": r.get("counterpart_country_name"),
        "counterpart_city": r.get("counterpart_city"),
        "counterpart_occurred_at": _iso(r.get("counterpart_occurred_at")),
        "counterpart_ended_at": _iso(r.get("counterpart_ended_at")),
        "counterpart_published_at": _iso(r.get("counterpart_published_at")),
        "counterpart_source_updated_at": _iso(r.get("counterpart_source_updated_at")),
        "counterpart_is_parent_event": bool(
            r.get("counterpart_is_parent_event", False)
        ),
        "counterpart_parent_event_id": (
            str(r["counterpart_parent_event_id"])
            if r.get("counterpart_parent_event_id") is not None
            else None
        ),
        "counterpart_event_size": r.get("counterpart_event_size"),
        "counterpart_event_scope": r.get("counterpart_event_scope"),
        "counterpart_subevent_count": int(r.get("counterpart_subevent_count") or 0),
        "start_time": _iso(r.get("start_time")),
        "end_time": _iso(r.get("end_time")),
        "effective_at": _iso(r.get("effective_at")),
        "freshness": round(float(r.get("freshness") or 0.0), 4),
        "weight": round(float(r.get("weight") or 0.0), 4),
        "is_ongoing": bool(r.get("is_ongoing", False)),
        "sources": r.get("sources") or [],
        "also_published_on": r.get("also_published_on") or [],
        "article_copies_count": int(r.get("article_copies_count") or 1),
    }


def _normalize_dsn(database_url: str) -> str:
    return (
        database_url.replace("cockroachdb+asyncpg://", "postgresql://")
        .replace("postgresql+asyncpg://", "postgresql://")
        .replace("cockroachdb://", "postgresql://")
    )


async def _apply_media_ratings_sql(conn: asyncpg.Connection) -> int:
    """Discover unrated media domains (filtered out by default) & propagate ratings + media_hidden."""
    now = datetime.now(UTC).replace(tzinfo=None)
    has_media_hidden = bool(
        await conn.fetchval(
            "SELECT COUNT(*) = 1 FROM information_schema.columns "
            "WHERE table_name = 'entity' AND column_name = 'media_hidden'"
        )
    )
    has_visible_col = bool(
        await conn.fetchval(
            "SELECT COUNT(*) = 1 FROM information_schema.columns "
            "WHERE table_name = 'media_outlet' AND column_name = 'is_visible'"
        )
    )
    has_filter_cols = bool(
        await conn.fetchval(
            "SELECT COUNT(*) = 2 FROM information_schema.columns "
            "WHERE table_name = 'media_outlet' AND column_name IN ('is_filtered_out', 'publication_count')"
        )
    )
    if has_visible_col:
        outlets = await conn.fetch(
            "SELECT domain, name, aliases_csv, political_leaning, reliability_tier, "
            "reliability_score, is_visible, is_filtered_out FROM media_outlet"
        )
    elif has_filter_cols:
        outlets = await conn.fetch(
            "SELECT domain, name, aliases_csv, political_leaning, reliability_tier, "
            "reliability_score, NOT (is_filtered_out OR reliability_tier = 'unrated') AS is_visible, "
            "is_filtered_out FROM media_outlet"
        )
    else:
        outlets = await conn.fetch(
            "SELECT domain, name, aliases_csv, political_leaning, reliability_tier, "
            "reliability_score, true AS is_visible, false AS is_filtered_out FROM media_outlet"
        )

    by_domain: dict[str, dict[str, Any]] = {}
    by_alias: dict[str, dict[str, Any]] = {}
    for r in outlets:
        row_d = dict(r)
        dom = str(r["domain"]).lower().strip()
        by_domain[dom] = row_d
        by_alias[dom] = row_d
        by_alias[str(r["name"]).lower().strip()] = row_d
        if r["aliases_csv"]:
            for part in str(r["aliases_csv"]).split(","):
                alias = part.strip().lower()
                if alias:
                    by_alias[alias] = row_d

    pubs = await conn.fetch(
        "SELECT id, url, publisher, media_leaning, media_reliability"
        + (", media_hidden" if has_media_hidden else ", false AS media_hidden")
        + " FROM entity WHERE type = 'publication'"
    )

    def _extract_host(raw_val: str | None) -> str | None:
        if not raw_val:
            return None
        s = raw_val.strip()
        if not s:
            return None
        if "://" not in s:
            s = "https://" + s
        try:
            host = (urlparse(s).hostname or "").lower().strip(".")
        except ValueError:
            return None
        for pref in ("www.", "m.", "amp.", "mobile."):
            host = host.removeprefix(pref)
        return host or None

    def _match_outlet(url: str | None, publisher: str | None) -> dict[str, Any] | None:
        host = _extract_host(url)
        if host:
            if host in by_domain:
                return by_domain[host]
            parts = host.split(".")
            for i in range(1, max(1, len(parts) - 1)):
                parent = ".".join(parts[i:])
                if parent in by_domain:
                    return by_domain[parent]
        if publisher:
            pk = publisher.strip().lower()
            if pk in by_alias:
                return by_alias[pk]
            if pk in by_domain:
                return by_domain[pk]
        return None

    counts_by_domain: dict[str, int] = dict.fromkeys(by_domain, 0)
    discovered_names: dict[str, str] = {}

    upd_ids: list[uuid.UUID] = []
    upd_lean: list[str | None] = []
    upd_rel: list[float | None] = []
    upd_hidden: list[bool] = []

    for p in pubs:
        matched = _match_outlet(p["url"], p["publisher"])
        if matched is not None:
            dom = str(matched["domain"]).lower().strip()
            counts_by_domain[dom] = counts_by_domain.get(dom, 0) + 1
            tier = str(matched["reliability_tier"]).lower()
            hidden = not bool(matched["is_visible"])
            if tier != "unrated":
                lean: str | None = str(matched["political_leaning"])
                rel: float | None = round(float(matched["reliability_score"]), 3)
            else:
                lean = None
                rel = None
        else:
            discovered_dom = _extract_host(p["url"]) or _extract_host(p["publisher"])
            if discovered_dom and "." in discovered_dom and len(discovered_dom) <= 155:
                counts_by_domain[discovered_dom] = (
                    counts_by_domain.get(discovered_dom, 0) + 1
                )
                if discovered_dom not in discovered_names:
                    plbl = str(p["publisher"] or "").strip()
                    discovered_names[discovered_dom] = (
                        plbl
                        if plbl
                        and plbl.lower() not in {"rss_feed", "gdelt", "news"}
                        and len(plbl) <= 120
                        else discovered_dom
                    )
            lean = None
            rel = None
            hidden = True

        if (
            p["media_leaning"] != lean
            or p["media_reliability"] != rel
            or (has_media_hidden and bool(p["media_hidden"]) != hidden)
        ):
            upd_ids.append(p["id"])
            upd_lean.append(lean)
            upd_rel.append(rel)
            upd_hidden.append(hidden)

    if has_filter_cols and counts_by_domain:
        new_doms = [
            d for d, c in counts_by_domain.items() if d not in by_domain and c > 0
        ]
        for off in range(0, len(new_doms), 300):
            batch_d = new_doms[off : off + 300]
            if has_visible_col:
                await conn.execute(
                    """
                    INSERT INTO media_outlet
                        (domain, name, political_leaning, leaning_score, reliability_tier,
                         reliability_score, is_state_media, is_visible, is_filtered_out,
                         publication_count, human_verified, updated_at)
                    SELECT u.dom, u.nm, 'unknown', 0.0, 'unrated', 0.5, false, false, true,
                           u.cnt, false, $4::timestamp
                    FROM unnest($1::text[], $2::text[], $3::int8[]) AS u(dom, nm, cnt)
                    ON CONFLICT (domain) DO NOTHING
                    """,
                    batch_d,
                    [discovered_names.get(d, d) for d in batch_d],
                    [counts_by_domain[d] for d in batch_d],
                    now,
                )
            else:
                await conn.execute(
                    """
                    INSERT INTO media_outlet
                        (domain, name, political_leaning, leaning_score, reliability_tier,
                         reliability_score, is_state_media, is_filtered_out, publication_count,
                         human_verified, updated_at)
                    SELECT u.dom, u.nm, 'unknown', 0.0, 'unrated', 0.5, false, true, u.cnt, false, $4::timestamp
                    FROM unnest($1::text[], $2::text[], $3::int8[]) AS u(dom, nm, cnt)
                    ON CONFLICT (domain) DO NOTHING
                    """,
                    batch_d,
                    [discovered_names.get(d, d) for d in batch_d],
                    [counts_by_domain[d] for d in batch_d],
                    now,
                )
        all_doms = list(counts_by_domain.keys())
        for off in range(0, len(all_doms), 500):
            batch_d = all_doms[off : off + 500]
            await conn.execute(
                """
                UPDATE media_outlet AS m
                SET publication_count = u.cnt
                FROM unnest($1::text[], $2::int8[]) AS u(dom, cnt)
                WHERE m.domain = u.dom
                """,
                batch_d,
                [counts_by_domain[d] for d in batch_d],
            )

    for off in range(0, len(upd_ids), 500):
        sl = slice(off, off + 500)
        if has_media_hidden:
            await conn.execute(
                """
                UPDATE entity AS e
                SET media_leaning = u.leaning,
                    media_reliability = u.rel,
                    media_hidden = u.hidden
                FROM unnest($1::uuid[], $2::text[], $3::float8[], $4::bool[]) AS u(id, leaning, rel, hidden)
                WHERE e.id = u.id
                """,
                upd_ids[sl],
                upd_lean[sl],
                upd_rel[sl],
                upd_hidden[sl],
            )
        else:
            await conn.execute(
                """
                UPDATE entity AS e
                SET media_leaning = u.leaning, media_reliability = u.rel
                FROM unnest($1::uuid[], $2::text[], $3::float8[]) AS u(id, leaning, rel)
                WHERE e.id = u.id
                """,
                upd_ids[sl],
                upd_lean[sl],
                upd_rel[sl],
            )
    return len(upd_ids)


async def _cluster_active_publications(
    conn: asyncpg.Connection,
    *,
    publication_ids: Sequence[uuid.UUID] | None,
    lookback_hours: float,
    max_publications: int,
    min_similarity: float,
    embedder: EmbeddingProvider | None = None,
) -> tuple[int, int, int, set[uuid.UUID], set[uuid.UUID]]:
    """Embed active/new publications with the active exchangeable provider and match onto ±lookback_hours Events."""
    enc = embedder or get_default_embedder()
    pub_vec_ver = enc.pub_vector_version
    ev_vec_ver = enc.event_vector_version
    now = datetime.now(UTC).replace(tzinfo=None)
    cutoff = now - timedelta(hours=lookback_hours)

    if publication_ids is not None:
        target_pubs = await conn.fetch(
            """
            SELECT id, name, description, country_code, published_at, occurred_at, ingested_at
            FROM entity
            WHERE type = 'publication' AND id = ANY($1::uuid[])
            """,
            list(publication_ids),
        )
    else:
        target_pubs = await conn.fetch(
            """
            SELECT e.id, e.name, e.description, e.country_code, e.published_at, e.occurred_at, e.ingested_at
            FROM entity e
            LEFT JOIN entity_vector ev
              ON ev.entity_id = e.id AND ev.vector_version = $1
            WHERE e.type = 'publication'
              AND ev.entity_id IS NULL
              AND COALESCE(e.published_at, e.occurred_at, e.ingested_at) >= $2
            ORDER BY e.published_at DESC NULLS LAST
            LIMIT $3
            """,
            pub_vec_ver,
            cutoff,
            max_publications,
        )

    if not target_pubs:
        return 0, 0, 0, set(), set()

    pub_times = [
        p["published_at"] or p["occurred_at"] or p["ingested_at"]
        for p in target_pubs
        if (p["published_at"] or p["occurred_at"] or p["ingested_at"]) is not None
    ]
    win_start = (
        (min(pub_times) - timedelta(hours=lookback_hours)) if pub_times else cutoff
    )
    win_end = (
        (max(pub_times) + timedelta(hours=lookback_hours))
        if pub_times
        else now + timedelta(hours=24)
    )

    candidate_events = await conn.fetch(
        """
        SELECT id, name, description, country_code, occurred_at, published_at, ingested_at
        FROM entity
        WHERE type = 'event'
          AND COALESCE(occurred_at, published_at, ingested_at) >= $1
          AND COALESCE(occurred_at, published_at, ingested_at) <= $2
        ORDER BY occurred_at DESC NULLS LAST
        LIMIT 6000
        """,
        win_start,
        win_end,
    )

    pub_id_list = [p["id"] for p in target_pubs]
    ev_id_list = [e["id"] for e in candidate_events]
    ev_by_id = {e["id"]: e for e in candidate_events}

    pub_entities: dict[uuid.UUID, set[uuid.UUID]] = defaultdict(set)
    existing_pub_events: dict[uuid.UUID, set[uuid.UUID]] = defaultdict(set)
    for row in await conn.fetch(
        """
        SELECT source_id, target_id, target_type
        FROM connection
        WHERE source_id = ANY($1::uuid[]) AND label = 'MENTIONS'
        """,
        pub_id_list,
    ):
        if row["target_type"] == "event":
            existing_pub_events[row["source_id"]].add(row["target_id"])
        else:
            pub_entities[row["source_id"]].add(row["target_id"])

    event_entities: dict[uuid.UUID, set[uuid.UUID]] = defaultdict(set)
    event_persons: dict[uuid.UUID, set[uuid.UUID]] = defaultdict(set)
    if ev_id_list:
        for row in await conn.fetch(
            """
            SELECT source_id, target_id, label, source_type, target_type
            FROM connection
            WHERE (target_id = ANY($1::uuid[]) AND label = 'ATTENDED')
               OR (source_id = ANY($1::uuid[]) AND label = 'LOCATED_IN')
            """,
            ev_id_list,
        ):
            if row["label"] == "ATTENDED":
                event_entities[row["target_id"]].add(row["source_id"])
                if row["source_type"] == "person":
                    event_persons[row["target_id"]].add(row["source_id"])
            else:
                event_entities[row["source_id"]].add(row["target_id"])

    # Load already-persisted event vectors for the active model version
    cached_ev_vecs: dict[uuid.UUID, list[float]] = {}
    if ev_id_list:
        for off in range(0, len(ev_id_list), 1000):
            for vr in await conn.fetch(
                """
                SELECT entity_id, vector_json
                FROM entity_vector
                WHERE entity_id = ANY($1::uuid[]) AND vector_version = $2
                """,
                ev_id_list[off : off + 1000],
                ev_vec_ver,
            ):
                try:
                    parsed = json.loads(vr["vector_json"])
                    if isinstance(parsed, list) and len(parsed) > 0:
                        cached_ev_vecs[vr["entity_id"]] = [float(x) for x in parsed]
                except (TypeError, ValueError):
                    continue

    event_vecs: dict[uuid.UUID, list[float]] = {}
    new_ev_vec_rows: list[tuple[uuid.UUID, int, str, float, int, str, datetime]] = []

    uncached_events = [ev for ev in candidate_events if ev["id"] not in cached_ev_vecs]
    event_vecs.update(cached_ev_vecs)

    if uncached_events:
        ev_texts = [
            format_embedding_text(
                title=ev["name"],
                description=ev["description"],
                country_code=ev["country_code"],
            )
            for ev in uncached_events
        ]
        ev_batch_vecs = enc.embed_texts(ev_texts)
        for ev, text_val, vec in zip(
            uncached_events, ev_texts, ev_batch_vecs, strict=True
        ):
            eid = ev["id"]
            event_vecs[eid] = vec
            new_ev_vec_rows.append(
                (
                    eid,
                    len(vec),
                    json.dumps(vec),
                    1.0,
                    max(1, len(text_val.split())),
                    ev_vec_ver,
                    now,
                )
            )

    pub_texts = [
        format_embedding_text(
            title=pub["name"],
            description=pub["description"],
            country_code=pub["country_code"],
        )
        for pub in target_pubs
    ]
    pub_batch_vecs = enc.embed_texts(pub_texts)

    pub_vec_rows: list[tuple[uuid.UUID, int, str, float, int, str, datetime]] = []
    new_links: list[tuple[uuid.UUID, uuid.UUID, uuid.UUID, str, datetime | None]] = []
    touched_events: set[uuid.UUID] = set()
    touched_people: set[uuid.UUID] = set()

    # Vectorized cosine similarity matrix (N_pubs x N_events) finds cross-lingual matches in ~10ms
    pub_dim = len(pub_batch_vecs[0]) if pub_batch_vecs else enc.dim
    ordered_ev_ids = [
        ev["id"]
        for ev in candidate_events
        if ev["id"] in event_vecs and len(event_vecs[ev["id"]]) == pub_dim
    ]
    sim_matrix: np.ndarray | None = None
    if ordered_ev_ids and pub_batch_vecs:
        ev_mat = np.asarray(
            [event_vecs[eid] for eid in ordered_ev_ids], dtype=np.float32
        )
        pub_mat = np.asarray(pub_batch_vecs, dtype=np.float32)
        sim_matrix = pub_mat @ ev_mat.T

    for p_idx, (pub, p_text, p_vec) in enumerate(
        zip(target_pubs, pub_texts, pub_batch_vecs, strict=True)
    ):
        pid = pub["id"]
        p_ents = pub_entities.get(pid, set())
        p_time = pub["published_at"] or pub["occurred_at"] or pub["ingested_at"]
        pub_vec_rows.append(
            (
                pid,
                len(p_vec),
                json.dumps(p_vec),
                1.0,
                max(1, len(p_text.split())),
                pub_vec_ver,
                now,
            )
        )

        if sim_matrix is None:
            continue

        sim_row = sim_matrix[p_idx]
        cand_indices = np.flatnonzero(sim_row >= 0.48)
        if cand_indices.size == 0:
            continue

        already = existing_pub_events.get(pid, set())
        matches: list[tuple[float, uuid.UUID]] = []
        for c_idx in cand_indices.tolist():
            eid = ordered_ev_ids[c_idx]
            if eid in already:
                continue
            ev = ev_by_id[eid]
            e_ents = event_entities.get(eid, set())
            sim = _pub_event_score(
                cos_sim=float(sim_row[c_idx]),
                pub_entities=p_ents,
                event_entities=e_ents,
                pub_time=p_time,
                event_time=ev["occurred_at"] or ev["published_at"] or ev["ingested_at"],
            )
            eff_threshold = (
                min_similarity
                if (p_ents and e_ents and (p_ents & e_ents))
                else max(min_similarity, 0.66)
            )
            if sim >= eff_threshold:
                matches.append((sim, eid))
        matches.sort(key=lambda pair: pair[0], reverse=True)

        for sim, eid in matches[:3]:
            cid = uuid.UUID(connection_uuid(str(pid), str(eid), "MENTIONS", None, None))
            ev_dt = (
                p_time or ev_by_id[eid]["occurred_at"] or ev_by_id[eid]["published_at"]
            )
            new_links.append(
                (
                    cid,
                    pid,
                    eid,
                    f"Grouped via pretrained multilingual embedding (sim={sim:.2f})",
                    ev_dt,
                )
            )
            touched_events.add(eid)
            touched_people.update(event_persons.get(eid, ()))

    # Bulk upsert vectors
    all_vecs = [*new_ev_vec_rows, *pub_vec_rows]
    for off in range(0, len(all_vecs), 500):
        chunk = all_vecs[off : off + 500]
        await conn.execute(
            """
            INSERT INTO entity_vector
                (entity_id, vector_dim, vector_json, norm, feature_count, vector_version, updated_at)
            SELECT u.id, u.dim, u.vjson, u.norm, u.fcnt, u.ver, u.upd
            FROM unnest(
                $1::uuid[], $2::int4[], $3::text[], $4::float8[],
                $5::int4[], $6::text[], $7::timestamp[]
            ) AS u(id, dim, vjson, norm, fcnt, ver, upd)
            ON CONFLICT (entity_id) DO UPDATE SET
                vector_dim = EXCLUDED.vector_dim,
                vector_json = EXCLUDED.vector_json,
                norm = EXCLUDED.norm,
                feature_count = EXCLUDED.feature_count,
                vector_version = EXCLUDED.vector_version,
                updated_at = EXCLUDED.updated_at
            """,
            [r[0] for r in chunk],
            [r[1] for r in chunk],
            [r[2] for r in chunk],
            [r[3] for r in chunk],
            [r[4] for r in chunk],
            [r[5] for r in chunk],
            [r[6] for r in chunk],
        )

    # Bulk insert deterministic MENTIONS connections
    links_created = 0
    for off in range(0, len(new_links), 500):
        link_chunk = new_links[off : off + 500]
        res = await conn.execute(
            """
            INSERT INTO connection
                (id, source_id, target_id, source_type, target_type, effective_at,
                 label, description, origin, freshness, weight, smart_rank_score)
            SELECT u.id, u.src, u.dst, 'publication', 'event', u.eff,
                   'MENTIONS', u.descr, 'ingested', 0.85, 0.85, 0.0
            FROM unnest(
                $1::uuid[], $2::uuid[], $3::uuid[], $4::text[], $5::timestamp[]
            ) AS u(id, src, dst, descr, eff)
            ON CONFLICT (id) DO NOTHING
            """,
            [r[0] for r in link_chunk],
            [r[1] for r in link_chunk],
            [r[2] for r in link_chunk],
            [r[3] for r in link_chunk],
            [r[4] for r in link_chunk],
        )
        try:
            links_created += int(res.split()[-1])
        except (ValueError, IndexError):
            links_created += len(link_chunk)

    return (
        len(pub_vec_rows),
        len(new_ev_vec_rows),
        links_created,
        touched_events,
        touched_people,
    )


async def precompute_event_mention_projections(
    conn: asyncpg.Connection,
    *,
    event_ids: Sequence[uuid.UUID] | None = None,
    limit_events: int = 2000,
) -> int:
    """Pre-group identical cross-page articles into `event_mention_projection`."""
    now = datetime.now(UTC).replace(tzinfo=None)
    if event_ids is not None:
        target_eids = list(dict.fromkeys(event_ids))
    else:
        rows = await conn.fetch(
            """
            SELECT e.id
            FROM entity e
            LEFT JOIN (
                SELECT DISTINCT event_id FROM event_mention_projection
            ) p ON p.event_id = e.id
            WHERE e.type = 'event' AND p.event_id IS NULL
            ORDER BY e.relevance_score DESC, e.occurred_at DESC NULLS LAST
            LIMIT $1
            """,
            limit_events,
        )
        target_eids = [r["id"] for r in rows]

    if not target_eids:
        return 0

    has_parent_col = bool(
        await conn.fetchval(
            "SELECT COUNT(*) = 1 FROM information_schema.columns "
            "WHERE table_name = 'entity' AND column_name = 'parent_event_id'"
        )
    )
    has_media_hidden_col = bool(
        await conn.fetchval(
            "SELECT COUNT(*) = 1 FROM information_schema.columns "
            "WHERE table_name = 'entity' AND column_name = 'media_hidden'"
        )
    )
    hidden_filter_sql = " AND pub.media_hidden = false" if has_media_hidden_col else ""

    total_written = 0
    for off in range(0, len(target_eids), 250):
        batch_eids = target_eids[off : off + 250]
        if has_parent_col:
            # For Parent Events, roll up mentions from both direct links AND all child sub-events
            raw_rows = await conn.fetch(
                f"""
                WITH target_map AS (
                    SELECT unnest($1::uuid[]) AS root_event_id, unnest($1::uuid[]) AS member_event_id
                    UNION ALL
                    SELECT e.parent_event_id AS root_event_id, e.id AS member_event_id
                    FROM entity e
                    WHERE e.parent_event_id = ANY($1::uuid[])
                )
                SELECT
                    tm.root_event_id AS event_id,
                    c.id,
                    c.label,
                    c.description,
                    c.start_time,
                    c.end_time,
                    c.effective_at,
                    c.freshness,
                    c.weight,
                    pub.id AS counterpart_id,
                    pub.name AS counterpart_name,
                    pub.type AS counterpart_type,
                    pub.description AS counterpart_description,
                    pub.url AS counterpart_url,
                    pub.publisher AS counterpart_publisher,
                    pub.country_code AS counterpart_country_code,
                    pub.country_name AS counterpart_country_name,
                    pub.city AS counterpart_city,
                    pub.occurred_at AS counterpart_occurred_at,
                    pub.ended_at AS counterpart_ended_at,
                    pub.published_at AS counterpart_published_at,
                    pub.source_updated_at AS counterpart_source_updated_at
                FROM target_map tm
                JOIN connection c ON c.target_id = tm.member_event_id
                JOIN entity pub ON pub.id = c.source_id
                WHERE c.source_type = 'publication'{hidden_filter_sql}
                ORDER BY tm.root_event_id, c.weight DESC, c.freshness DESC, c.effective_at DESC NULLS LAST, c.id DESC
                """,
                batch_eids,
            )
        else:
            raw_rows = await conn.fetch(
                f"""
                SELECT
                    c.target_id AS event_id,
                    c.id,
                    c.label,
                    c.description,
                    c.start_time,
                    c.end_time,
                    c.effective_at,
                    c.freshness,
                    c.weight,
                    pub.id AS counterpart_id,
                    pub.name AS counterpart_name,
                    pub.type AS counterpart_type,
                    pub.description AS counterpart_description,
                    pub.url AS counterpart_url,
                    pub.publisher AS counterpart_publisher,
                    pub.country_code AS counterpart_country_code,
                    pub.country_name AS counterpart_country_name,
                    pub.city AS counterpart_city,
                    pub.occurred_at AS counterpart_occurred_at,
                    pub.ended_at AS counterpart_ended_at,
                    pub.published_at AS counterpart_published_at,
                    pub.source_updated_at AS counterpart_source_updated_at
                FROM connection c
                JOIN entity pub ON pub.id = c.source_id
                WHERE c.target_id = ANY($1::uuid[])
                  AND c.source_type = 'publication'{hidden_filter_sql}
                ORDER BY c.target_id, c.weight DESC, c.freshness DESC, c.effective_at DESC NULLS LAST, c.id DESC
                """,
                batch_eids,
            )
        by_event: dict[uuid.UUID, list[dict[str, Any]]] = defaultdict(list)
        seen_pub_per_ev: dict[uuid.UUID, set[uuid.UUID]] = defaultdict(set)
        for r in raw_rows:
            ev_key = r["event_id"]
            pub_key = r["counterpart_id"]
            if pub_key in seen_pub_per_ev[ev_key]:
                continue
            if len(by_event[ev_key]) < 250:
                seen_pub_per_ev[ev_key].add(pub_key)
                by_event[ev_key].append(dict(r))

        proj_eids: list[uuid.UUID] = []
        proj_ranks: list[int] = []
        proj_cids: list[uuid.UUID] = []
        proj_pids: list[uuid.UUID] = []
        proj_copies: list[int] = []
        proj_jsons: list[str] = []

        for eid in batch_eids:
            grouped = _group_event_mention_rows(by_event.get(eid, []))
            for rank_idx, payload in enumerate(grouped):
                proj_eids.append(eid)
                proj_ranks.append(rank_idx)
                proj_cids.append(uuid.UUID(payload["id"]))
                proj_pids.append(uuid.UUID(payload["counterpart_id"]))
                proj_copies.append(int(payload["article_copies_count"]))
                proj_jsons.append(json.dumps(payload, ensure_ascii=False))

        await conn.execute(
            "DELETE FROM event_mention_projection WHERE event_id = ANY($1::uuid[])",
            batch_eids,
        )
        for p_off in range(0, len(proj_eids), 500):
            sl = slice(p_off, p_off + 500)
            await conn.execute(
                """
                INSERT INTO event_mention_projection
                    (event_id, group_rank, canonical_connection_id, canonical_publication_id,
                     article_copies_count, payload_json, updated_at)
                SELECT u.eid, u.rk, u.cid, u.pid, u.cnt, u.js, $7::timestamp
                FROM unnest(
                    $1::uuid[], $2::int4[], $3::uuid[], $4::uuid[], $5::int4[], $6::text[]
                ) AS u(eid, rk, cid, pid, cnt, js)
                """,
                proj_eids[sl],
                proj_ranks[sl],
                proj_cids[sl],
                proj_pids[sl],
                proj_copies[sl],
                proj_jsons[sl],
                now,
            )
            total_written += len(proj_eids[sl])

    return total_written


def _partition_person_feed_candidates(
    cands: Sequence[dict[str, Any]],
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Select clean English Storylines for a person's feed card, excluding empty zombies and raw foreign noise.

    1. Drops orphaned empty Storylines (`is_parent_event=True` with `subevent_count == 0`).
    2. When active Storylines (`is_parent_event=True` and `subevent_count > 0`) exist, returns
       ONLY those unified Storylines as primary candidates and pushes raw sub-events below them.
    3. When a person has no Storylines materialized yet, only surfaces unparented raw events
       whose title is cleanly English (preventing raw Russian/Polish/Greek/German headlines from
       leaking onto the unified English feed).
    """
    valid_cands = [
        c
        for c in cands
        if not (
            bool(c.get("counterpart_is_parent_event"))
            and int(c.get("counterpart_subevent_count") or 0) <= 0
        )
    ]
    active_storylines = [
        c
        for c in valid_cands
        if bool(c.get("counterpart_is_parent_event"))
        and int(c.get("counterpart_subevent_count") or 0) > 0
    ]
    if active_storylines:
        active_ids = {c["counterpart_id"] for c in active_storylines}
        suppressed = [c for c in valid_cands if c["counterpart_id"] not in active_ids]
        return active_storylines, suppressed

    english_raw: list[dict[str, Any]] = []
    suppressed_raw: list[dict[str, Any]] = []
    for c in valid_cands:
        if c.get("counterpart_parent_event_id") is None and is_likely_english(
            str(c.get("counterpart_name") or "")
        ):
            english_raw.append(c)
        else:
            suppressed_raw.append(c)
    return english_raw, suppressed_raw


async def precompute_person_feed_projections(
    conn: asyncpg.Connection,
    *,
    person_ids: Sequence[uuid.UUID] | None = None,
    limit_people: int = 5000,
    max_events_per_person: int = 10,
) -> tuple[int, int]:
    """Precompute Smart MMR top events (`person_feed_projection`) + `connection.smart_rank_score`."""
    now = datetime.now(UTC).replace(tzinfo=None)
    if person_ids is not None:
        target_pids = list(dict.fromkeys(person_ids))
    else:
        rows = await conn.fetch(
            """
            SELECT e.id
            FROM entity e
            LEFT JOIN person_feed_projection p ON p.person_id = e.id
            WHERE e.type = 'person' AND e.is_journalist = false AND p.person_id IS NULL
            ORDER BY e.relevance_score DESC, e.connection_count DESC
            LIMIT $1
            """,
            limit_people,
        )
        target_pids = [r["id"] for r in rows]

    if not target_pids:
        return 0, 0

    has_parent_cols = bool(
        await conn.fetchval(
            "SELECT COUNT(*) = 5 FROM information_schema.columns "
            "WHERE table_name = 'entity' AND column_name IN "
            "('is_parent_event', 'parent_event_id', 'event_size', 'event_scope', 'subevent_count')"
        )
    )
    parent_select_sql = (
        ", e.is_parent_event AS counterpart_is_parent_event"
        ", e.parent_event_id AS counterpart_parent_event_id"
        ", e.event_size AS counterpart_event_size"
        ", e.event_scope AS counterpart_event_scope"
        ", e.subevent_count AS counterpart_subevent_count"
        if has_parent_cols
        else ""
    )

    projections_written = 0
    smart_ranks_updated = 0

    for off in range(0, len(target_pids), 200):
        batch_pids = target_pids[off : off + 200]

        # 1. Breakdown counts per person in 1 indexed query
        bd_rows = await conn.fetch(
            """
            SELECT anchor_id, cp_type, count(*) AS cnt
            FROM (
                SELECT source_id AS anchor_id, target_type AS cp_type
                FROM connection
                WHERE source_id = ANY($1::uuid[]) AND target_type IS NOT NULL
                UNION ALL
                SELECT target_id AS anchor_id, source_type AS cp_type
                FROM connection
                WHERE target_id = ANY($1::uuid[]) AND source_type IS NOT NULL
            ) t
            GROUP BY anchor_id, cp_type
            """,
            batch_pids,
        )
        breakdowns: dict[uuid.UUID, dict[str, int]] = defaultdict(dict)
        for r in bd_rows:
            breakdowns[r["anchor_id"]][str(r["cp_type"])] = int(r["cnt"])

        # 2. Top 60 candidate events per person in 1 windowed query (active Storylines first, zero empty zombies)
        empty_storyline_filter = (
            "AND NOT (e.is_parent_event = true AND COALESCE(e.subevent_count, 0) = 0)"
            if has_parent_cols
            else ""
        )
        storyline_rank_order = (
            "(e.is_parent_event AND COALESCE(e.subevent_count, 0) > 0) DESC, "
            if has_parent_cols
            else ""
        )
        ev_rows = await conn.fetch(
            f"""
            WITH ranked AS (
                SELECT
                    c.source_id AS person_id,
                    c.id,
                    c.label,
                    c.description,
                    c.start_time,
                    c.end_time,
                    c.effective_at,
                    c.freshness,
                    c.weight,
                    e.id AS counterpart_id,
                    e.name AS counterpart_name,
                    e.type AS counterpart_type,
                    e.description AS counterpart_description,
                    e.url AS counterpart_url,
                    e.publisher AS counterpart_publisher,
                    e.country_code AS counterpart_country_code,
                    e.country_name AS counterpart_country_name,
                    e.city AS counterpart_city,
                    e.occurred_at AS counterpart_occurred_at,
                    e.ended_at AS counterpart_ended_at,
                    e.published_at AS counterpart_published_at,
                    e.source_updated_at AS counterpart_source_updated_at
                    {parent_select_sql},
                    ROW_NUMBER() OVER (
                        PARTITION BY c.source_id
                        ORDER BY {storyline_rank_order}c.weight DESC, c.freshness DESC, c.effective_at DESC NULLS LAST, c.id DESC
                    ) AS rn
                FROM connection c
                JOIN entity e ON e.id = c.target_id
                WHERE c.source_id = ANY($1::uuid[])
                  AND c.target_type = 'event'
                  AND e.type = 'event'
                  {empty_storyline_filter}
            )
            SELECT *
            FROM ranked
            WHERE rn <= 60
            """,
            batch_pids,
        )
        by_person: dict[uuid.UUID, list[dict[str, Any]]] = defaultdict(list)
        for r in ev_rows:
            by_person[r["person_id"]].append(dict(r))

        proj_pids: list[uuid.UUID] = []
        proj_events_json: list[str] = []
        proj_bd_json: list[str] = []
        proj_ev_counts: list[int] = []
        conn_rank_ids: list[uuid.UUID] = []
        conn_rank_scores: list[float] = []

        for pid in batch_pids:
            cands = by_person.get(pid, [])
            primary_cands, suppressed_cands = _partition_person_feed_candidates(cands)

            ranked_all = _rank_events_mmr(primary_cands)
            for item_dict, score_val in ranked_all:
                conn_rank_ids.append(item_dict["id"])
                conn_rank_scores.append(score_val)
            # Push folded child sub-events cleanly below primary/parent events in SQL ordering
            for sup in suppressed_cands:
                conn_rank_ids.append(sup["id"])
                conn_rank_scores.append(0.0001)

            fresh_only = [
                item_dict
                for item_dict, _ in ranked_all
                if float(item_dict.get("freshness") or 0.0) >= 0.18
            ]
            if fresh_only:
                selected_top = fresh_only[:max_events_per_person]
            else:
                selected_top = [item_dict for item_dict, _ in ranked_all[:2]]

            serialized = [_serialize_connection_row(x) for x in selected_top]
            bd = breakdowns.get(pid, {})
            proj_pids.append(pid)
            proj_events_json.append(json.dumps(serialized, ensure_ascii=False))
            proj_bd_json.append(json.dumps(bd))
            proj_ev_counts.append(int(bd.get("event", len(cands))))

        # Bulk update connection.smart_rank_score
        for c_off in range(0, len(conn_rank_ids), 500):
            sl = slice(c_off, c_off + 500)
            await conn.execute(
                """
                UPDATE connection AS c
                SET smart_rank_score = u.score
                FROM unnest($1::uuid[], $2::float8[]) AS u(id, score)
                WHERE c.id = u.id
                """,
                conn_rank_ids[sl],
                conn_rank_scores[sl],
            )
            smart_ranks_updated += len(conn_rank_ids[sl])

        # Bulk upsert person_feed_projection
        await conn.execute(
            """
            INSERT INTO person_feed_projection
                (person_id, top_events_json, connection_breakdown_json, event_count, updated_at)
            SELECT u.pid, u.ev_json, u.bd_json, u.ev_cnt, $5::timestamp
            FROM unnest(
                $1::uuid[], $2::text[], $3::text[], $4::int4[]
            ) AS u(pid, ev_json, bd_json, ev_cnt)
            ON CONFLICT (person_id) DO UPDATE SET
                top_events_json = EXCLUDED.top_events_json,
                connection_breakdown_json = EXCLUDED.connection_breakdown_json,
                event_count = EXCLUDED.event_count,
                updated_at = EXCLUDED.updated_at
            """,
            proj_pids,
            proj_events_json,
            proj_bd_json,
            proj_ev_counts,
            now,
        )
        projections_written += len(proj_pids)

    return projections_written, smart_ranks_updated


def _iso_dt(val: datetime | None) -> str | None:
    if val is None:
        return None
    return val.replace(tzinfo=None).isoformat()


async def precompute_person_feed_scope_rankings(
    conn: asyncpg.Connection,
    *,
    top_n_per_scope: int = 600,
    max_events_per_person: int = 3,
    force_refresh_projections: bool = False,
) -> int:
    """Materialize batch-ranked homepage feed pages (`person_feed_scope_rank` + `person_feed_scope_meta`).

    Eliminates 100% of live `SELECT COUNT(*)`, multi-country `IN (...)` sorts, and
    runtime connection/freshness computation when serving `/` (World, Europe, US, Poland).
    """
    has_tables = bool(
        await conn.fetchval(
            "SELECT COUNT(*) = 2 FROM information_schema.tables "
            "WHERE table_name IN ('person_feed_scope_rank', 'person_feed_scope_meta')"
        )
    )
    if not has_tables:
        return 0

    now = datetime.now(UTC).replace(tzinfo=None)
    # Load DB-editable `geo_scope` overrides merged over YAML defaults
    active_scopes: dict[str, tuple[str, ...] | None] = dict(FEED_SCOPE_COUNTRIES)
    has_geo_scope = bool(
        await conn.fetchval(
            "SELECT COUNT(*) = 1 FROM information_schema.tables WHERE table_name = 'geo_scope'"
        )
    )
    if has_geo_scope:
        for grow in await conn.fetch(
            "SELECT scope_key, country_codes_csv FROM geo_scope "
            "WHERE scope_key = ANY($1::text[])",
            ["EUROPE", "US", "POLAND"],
        ):
            codes = tuple(
                c.strip().upper()
                for c in str(grow["country_codes_csv"] or "").split(",")
                if c.strip()
            )
            if codes:
                active_scopes[str(grow["scope_key"]).upper()] = codes

    scope_totals: dict[str, int] = {}
    scope_rows: dict[str, list[dict[str, Any]]] = {}
    all_needed_pids: list[uuid.UUID] = []
    seen_pids: set[uuid.UUID] = set()

    for scope_key, countries in active_scopes.items():
        if countries is None:
            tot = int(
                await conn.fetchval(
                    "SELECT COUNT(*) FROM entity WHERE type = 'person' AND is_journalist = false"
                )
                or 0
            )
            rows = await conn.fetch(
                """
                SELECT id, type, name, description, url, publisher, media_leaning,
                       media_reliability, media_hidden, country_code, country_name,
                       region, city, latitude, longitude, place_kind,
                       occurred_at, ended_at, published_at, source_updated_at,
                       external_id, is_fictional, is_journalist, is_parent_event,
                       parent_event_id, event_size, event_scope, subevent_count,
                       origin, connection_count, relevance_score
                FROM entity
                WHERE type = 'person' AND is_journalist = false
                ORDER BY relevance_score DESC, connection_count DESC, id DESC
                LIMIT $1
                """,
                top_n_per_scope,
            )
        else:
            cc_list = list(countries)
            tot = int(
                await conn.fetchval(
                    """
                    SELECT COUNT(*) FROM entity
                    WHERE type = 'person' AND is_journalist = false
                      AND country_code = ANY($1::text[])
                    """,
                    cc_list,
                )
                or 0
            )
            rows = await conn.fetch(
                """
                SELECT id, type, name, description, url, publisher, media_leaning,
                       media_reliability, media_hidden, country_code, country_name,
                       region, city, latitude, longitude, place_kind,
                       occurred_at, ended_at, published_at, source_updated_at,
                       external_id, is_fictional, is_journalist, is_parent_event,
                       parent_event_id, event_size, event_scope, subevent_count,
                       origin, connection_count, relevance_score
                FROM entity
                WHERE type = 'person' AND is_journalist = false
                  AND country_code = ANY($1::text[])
                ORDER BY relevance_score DESC, connection_count DESC, id DESC
                LIMIT $2
                """,
                cc_list,
                top_n_per_scope,
            )
        scope_totals[scope_key] = tot
        scope_rows[scope_key] = [dict(r) for r in rows]
        for r in rows:
            pid = r["id"]
            if pid not in seen_pids:
                seen_pids.add(pid)
                all_needed_pids.append(pid)

    if not all_needed_pids:
        return 0

    # Ensure every person in the top 600 of World/Europe/US/Poland has fresh `person_feed_projection`
    existing_proj_rows = await conn.fetch(
        """
        SELECT person_id, top_events_json, updated_at
        FROM person_feed_projection
        WHERE person_id = ANY($1::uuid[])
        """,
        all_needed_pids,
    )
    existing_proj: dict[uuid.UUID, str] = {}
    stale_cutoff = now - timedelta(hours=6)
    missing_or_stale: list[uuid.UUID] = []
    seen_existing: set[uuid.UUID] = set()
    for pr in existing_proj_rows:
        pid = pr["person_id"]
        seen_existing.add(pid)
        existing_proj[pid] = str(pr["top_events_json"] or "[]")
        if force_refresh_projections or (
            pr["updated_at"] is not None and pr["updated_at"] < stale_cutoff
        ):
            missing_or_stale.append(pid)
    missing_or_stale.extend(pid for pid in all_needed_pids if pid not in seen_existing)

    if missing_or_stale:
        await precompute_person_feed_projections(
            conn,
            person_ids=missing_or_stale,
            max_events_per_person=max(10, max_events_per_person),
        )
        refreshed_rows = await conn.fetch(
            """
            SELECT person_id, top_events_json
            FROM person_feed_projection
            WHERE person_id = ANY($1::uuid[])
            """,
            missing_or_stale,
        )
        for pr in refreshed_rows:
            existing_proj[pr["person_id"]] = str(pr["top_events_json"] or "[]")

    total_written = 0
    for scope_key, people in scope_rows.items():
        ranks: list[int] = []
        pids: list[uuid.UUID] = []
        payloads: list[str] = []

        for idx, p in enumerate(people, start=1):
            pid = p["id"]
            raw_ev_json = existing_proj.get(pid, "[]")
            try:
                parsed_evs = json.loads(raw_ev_json)
                top_conns = (
                    parsed_evs[:max_events_per_person]
                    if isinstance(parsed_evs, list)
                    else []
                )
            except ValueError:
                top_conns = []

            card: dict[str, Any] = {
                "id": str(pid),
                "type": "person",
                "name": str(p["name"]),
                "description": p.get("description"),
                "url": p.get("url"),
                "publisher": p.get("publisher"),
                "media_leaning": p.get("media_leaning"),
                "media_reliability": (
                    float(p["media_reliability"])
                    if p.get("media_reliability") is not None
                    else None
                ),
                "media_hidden": bool(p.get("media_hidden") or False),
                "country_code": p.get("country_code"),
                "country_name": p.get("country_name"),
                "region": p.get("region"),
                "city": p.get("city"),
                "latitude": (
                    float(p["latitude"]) if p.get("latitude") is not None else None
                ),
                "longitude": (
                    float(p["longitude"]) if p.get("longitude") is not None else None
                ),
                "place_kind": p.get("place_kind"),
                "occurred_at": _iso_dt(p.get("occurred_at")),
                "ended_at": _iso_dt(p.get("ended_at")),
                "published_at": _iso_dt(p.get("published_at")),
                "source_updated_at": _iso_dt(p.get("source_updated_at")),
                "external_id": p.get("external_id"),
                "is_fictional": bool(p.get("is_fictional") or False),
                "is_journalist": False,
                "is_parent_event": False,
                "parent_event_id": None,
                "event_size": None,
                "event_scope": None,
                "subevent_count": 0,
                "i18n_json": None,
                "origin": str(p.get("origin") or "ingested"),
                "connection_count": int(p.get("connection_count") or 0),
                "relevance_score": float(p.get("relevance_score") or 0.0),
                "connection_breakdown": {},
                "top_connections": top_conns,
                "sources": [],
            }
            ranks.append(idx)
            pids.append(pid)
            payloads.append(json.dumps(card, ensure_ascii=False))

        # Atomically upsert this scope's ranked rows BEFORE trimming excess trailing ranks,
        # so live homepage readers NEVER observe an empty `person_feed_scope_rank` table.
        for off in range(0, len(ranks), 200):
            sl = slice(off, off + 200)
            await conn.execute(
                """
                INSERT INTO person_feed_scope_rank
                    (scope_key, rank_order, person_id, payload_json, updated_at)
                SELECT $1::text, u.rk, u.pid, u.js, $5::timestamp
                FROM unnest($2::int4[], $3::uuid[], $4::text[]) AS u(rk, pid, js)
                ON CONFLICT (scope_key, rank_order) DO UPDATE SET
                    person_id = EXCLUDED.person_id,
                    payload_json = EXCLUDED.payload_json,
                    updated_at = EXCLUDED.updated_at
                """,
                scope_key,
                ranks[sl],
                pids[sl],
                payloads[sl],
                now,
            )
            total_written += len(ranks[sl])
        await conn.execute(
            "DELETE FROM person_feed_scope_rank WHERE scope_key = $1 AND rank_order > $2",
            scope_key,
            len(ranks),
        )

        await conn.execute(
            """
            INSERT INTO person_feed_scope_meta
                (scope_key, total_count, materialized_count, updated_at)
            VALUES ($1, $2, $3, $4)
            ON CONFLICT (scope_key) DO UPDATE SET
                total_count = EXCLUDED.total_count,
                materialized_count = EXCLUDED.materialized_count,
                updated_at = EXCLUDED.updated_at
            """,
            scope_key,
            scope_totals[scope_key],
            len(ranks),
            now,
        )

    return total_written


async def precompute_admin_overview_projection(conn: asyncpg.Connection) -> bool:
    """Materialize the 1-row `admin_overview_projection` summary so `/api/admin/overview` serves in <15ms."""
    has_tbl = bool(
        await conn.fetchval(
            "SELECT COUNT(*) = 1 FROM information_schema.tables "
            "WHERE table_name = 'admin_overview_projection'"
        )
    )
    if not has_tbl:
        return False

    entity_rows = await conn.fetch(
        "SELECT type, COUNT(*) AS cnt FROM entity GROUP BY type"
    )
    entities_by_type: dict[str, int] = {
        "person": 0,
        "event": 0,
        "organization": 0,
        "place": 0,
        "publication": 0,
    }
    for r in entity_rows:
        entities_by_type[str(r["type"])] = int(r["cnt"])

    total_connections = int(await conn.fetchval("SELECT COUNT(*) FROM connection") or 0)
    total_outlets = int(await conn.fetchval("SELECT COUNT(*) FROM media_outlet") or 0)
    media_rows = await conn.fetch(
        """
        SELECT media_leaning, media_hidden, COUNT(*) AS cnt, AVG(media_reliability) AS avg_rel
        FROM entity
        WHERE type = 'publication'
        GROUP BY media_leaning, media_hidden
        """
    )
    media_by_leaning: dict[str, int] = {}
    rated_pubs = 0
    visible_pubs = 0
    hidden_pubs = 0
    rel_sum = 0.0
    for r in media_rows:
        cnt = int(r["cnt"])
        if r["media_hidden"]:
            hidden_pubs += cnt
        else:
            visible_pubs += cnt
        leaning = r["media_leaning"]
        key = str(leaning) if leaning else "unclassified"
        media_by_leaning[key] = media_by_leaning.get(key, 0) + cnt
        if leaning is not None and leaning != "unknown":
            rated_pubs += cnt
            if r["avg_rel"] is not None:
                rel_sum += float(r["avg_rel"]) * cnt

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
    now = datetime.now(UTC).replace(tzinfo=None)
    await conn.execute(
        """
        INSERT INTO admin_overview_projection (id, graph_json, media_distribution_json, updated_at)
        VALUES (1, $1, $2, $3)
        ON CONFLICT (id) DO UPDATE SET
            graph_json = EXCLUDED.graph_json,
            media_distribution_json = EXCLUDED.media_distribution_json,
            updated_at = EXCLUDED.updated_at
        """,
        json.dumps(graph, ensure_ascii=False),
        json.dumps(media_distribution, ensure_ascii=False),
        now,
    )
    return True


async def run_ingestion_precompute(
    database_url: str,
    *,
    publication_ids: Sequence[uuid.UUID] | None = None,
    person_ids: Sequence[uuid.UUID] | None = None,
    event_ids: Sequence[uuid.UUID] | None = None,
    drain_queue: bool = True,
    cluster_unembedded: bool = True,
    lookback_hours: float = 72.0,
    max_publications: int = 1000,
    limit_event_projections: int = 2000,
    limit_person_projections: int = 3000,
    group_parent_events: bool = True,
    min_parent_subevents: int = 3,
    max_events_to_embed: int = 5000,
    max_people_storylines: int = 600,
    rebuild_storylines: bool = False,
    storyline_llm_config: StorylineLLMConfig | None = None,
    embedder: EmbeddingProvider | None = None,
    pipeline_name: str = "projections",
    record_run: bool = True,
    force_refresh_feed_scopes: bool = False,
) -> PrecomputeStats:
    """Execute one offline/nearline precomputation pass directly from `caatch-pipelines`."""
    t0 = time.perf_counter()
    dsn = _normalize_dsn(database_url)
    conn = await asyncpg.connect(dsn, timeout=10.0, command_timeout=90.0)
    run_id = await start_pipeline_run_sql(conn, pipeline_name) if record_run else None
    try:
        with pipeline_log_context(
            pipeline_name, run_id=str(run_id) if run_id is not None else None
        ):
            pipeline_logger.info(
                "Starting %s (drain_queue=%s, cluster_unembedded=%s)",
                pipeline_name,
                drain_queue,
                cluster_unembedded,
            )
            max_attempts = 4
            for attempt in range(1, max_attempts + 1):
                try:
                    return await _run_ingestion_precompute_once(
                        conn,
                        t0=t0,
                        run_id=run_id,
                        drain_queue=drain_queue,
                        cluster_unembedded=cluster_unembedded,
                        publication_ids=publication_ids,
                        person_ids=person_ids,
                        event_ids=event_ids,
                        lookback_hours=lookback_hours,
                        max_publications=max_publications,
                        limit_event_projections=limit_event_projections,
                        limit_person_projections=limit_person_projections,
                        group_parent_events=group_parent_events,
                        min_parent_subevents=min_parent_subevents,
                        max_events_to_embed=max_events_to_embed,
                        max_people_storylines=max_people_storylines,
                        rebuild_storylines=rebuild_storylines,
                        storyline_llm_config=storyline_llm_config,
                        embedder=embedder,
                        pipeline_name=pipeline_name,
                        record_run=record_run,
                        force_refresh_feed_scopes=force_refresh_feed_scopes,
                    )
                except (
                    asyncpg.SerializationError,
                    asyncpg.DeadlockDetectedError,
                    asyncpg.PostgresError,
                ) as exc:
                    sqlstate = getattr(exc, "sqlstate", None)
                    msg_low = str(exc).lower()
                    is_retryable = sqlstate in {"40001", "40P01"} or (
                        "restart transaction" in msg_low
                        or "readwithinuncertaintyinterval" in msg_low
                    )
                    if not is_retryable or attempt >= max_attempts:
                        raise
                    delay = min(3.0, 0.25 * (2 ** (attempt - 1))) + random.uniform(
                        0.0, 0.2
                    )
                    pipeline_logger.warning(
                        "CockroachDB serialization retry %d/%d for %s in %.2fs: %s",
                        attempt,
                        max_attempts,
                        pipeline_name,
                        delay,
                        str(exc)[:220],
                    )
                    await asyncio.sleep(delay)
            raise RuntimeError(
                f"Exhausted retries for {pipeline_name}"
            )  # pragma: no cover
    except Exception as exc:
        duration_ms = round((time.perf_counter() - t0) * 1000.0, 2)
        with pipeline_log_context(
            pipeline_name, run_id=str(run_id) if run_id is not None else None
        ):
            pipeline_logger.error(
                "Pipeline %s failed after %.1fms: %s: %s",
                pipeline_name,
                duration_ms,
                type(exc).__name__,
                exc,
                exc_info=True,
            )
            if record_run:
                await finish_pipeline_run_sql(
                    conn,
                    run_id,
                    pipeline_name=pipeline_name,
                    status="failed",
                    duration_ms=duration_ms,
                    error_type=type(exc).__name__,
                    error_message=f"{type(exc).__name__}: {exc}",
                    error_traceback=traceback.format_exc(),
                )
        raise
    finally:
        await conn.close()


async def _run_ingestion_precompute_once(
    conn: asyncpg.Connection,
    *,
    t0: float,
    run_id: uuid.UUID | None,
    drain_queue: bool,
    cluster_unembedded: bool,
    publication_ids: Sequence[uuid.UUID] | None,
    person_ids: Sequence[uuid.UUID] | None,
    event_ids: Sequence[uuid.UUID] | None,
    lookback_hours: float,
    max_publications: int,
    limit_event_projections: int,
    limit_person_projections: int,
    group_parent_events: bool,
    min_parent_subevents: int,
    max_events_to_embed: int,
    max_people_storylines: int,
    rebuild_storylines: bool,
    storyline_llm_config: StorylineLLMConfig | None,
    embedder: EmbeddingProvider | None,
    pipeline_name: str,
    record_run: bool,
    force_refresh_feed_scopes: bool,
) -> PrecomputeStats:
    # Check if precompute tables exist yet (graceful on unmigrated DBs)
    has_queue = bool(
        await conn.fetchval(
            "SELECT COUNT(*) = 1 FROM information_schema.tables WHERE table_name = 'dirty_work_queue'"
        )
    )
    has_proj = bool(
        await conn.fetchval(
            "SELECT COUNT(*) = 2 FROM information_schema.tables "
            "WHERE table_name IN ('person_feed_projection', 'event_mention_projection')"
        )
    )

    queued_pub_ids: set[uuid.UUID] = set(publication_ids or ())
    queued_person_ids: set[uuid.UUID] = set(person_ids or ())
    queued_event_ids: set[uuid.UUID] = set(event_ids or ())
    run_media_sync = False
    queue_ids: list[uuid.UUID] = []

    if drain_queue and has_queue:
        q_rows = await conn.fetch(
            """
                    SELECT id, entity_id, entity_type, reason
                    FROM dirty_work_queue
                    WHERE processed_at IS NULL
                    ORDER BY created_at ASC
                    LIMIT 5000
                    """
        )
        for qr in q_rows:
            queue_ids.append(qr["id"])
            reason = str(qr["reason"])
            eid = qr["entity_id"]
            etype = qr["entity_type"]
            if reason == "media_outlet_updated":
                run_media_sync = True
            elif reason == "geo_scope_updated":
                force_refresh_feed_scopes = True
            elif eid is not None:
                if reason == "publication_created" or etype == "publication":
                    queued_pub_ids.add(eid)
                elif etype == "person":
                    queued_person_ids.add(eid)
                elif etype == "event":
                    queued_event_ids.add(eid)
                else:
                    queued_person_ids.add(eid)
                    queued_event_ids.add(eid)

        if q_rows:
            pipeline_logger.info(
                "Drained %d dirty_work_queue items (pubs=%d, people=%d, events=%d, media_sync=%s, scopes=%s)",
                len(q_rows),
                len(queued_pub_ids),
                len(queued_person_ids),
                len(queued_event_ids),
                run_media_sync,
                force_refresh_feed_scopes,
            )

    media_applied = 0
    if run_media_sync:
        t_st = time.perf_counter()
        with pipeline_log_context(pipeline_name, stage="media_ratings_sync"):
            pipeline_logger.info("Stage media_ratings_sync starting")
            try:
                media_applied = await _apply_media_ratings_sql(conn)
            except Exception as exc:
                emit_pipeline_stage_log(
                    pipeline_name,
                    "media_ratings_sync",
                    status="failed",
                    duration_ms=(time.perf_counter() - t_st) * 1000.0,
                    error_type=type(exc).__name__,
                    error_message=str(exc)[:1000],
                    error_traceback=traceback.format_exc(),
                )
                raise
            emit_pipeline_stage_log(
                pipeline_name,
                "media_ratings_sync",
                duration_ms=(time.perf_counter() - t_st) * 1000.0,
                stats={"media_ratings_applied": media_applied},
            )

    pubs_emb = 0
    evs_emb = 0
    links_created = 0
    if queued_pub_ids:
        t_st = time.perf_counter()
        with pipeline_log_context(pipeline_name, stage="cluster_queued_publications"):
            pipeline_logger.info(
                "Stage cluster_queued_publications starting (%d pubs)",
                len(queued_pub_ids),
            )
            try:
                pe, ee, lc, te, tp = await _cluster_active_publications(
                    conn,
                    publication_ids=list(queued_pub_ids),
                    lookback_hours=lookback_hours,
                    max_publications=max_publications,
                    min_similarity=0.64,
                    embedder=embedder,
                )
            except Exception as exc:
                emit_pipeline_stage_log(
                    pipeline_name,
                    "cluster_queued_publications",
                    status="failed",
                    duration_ms=(time.perf_counter() - t_st) * 1000.0,
                    error_type=type(exc).__name__,
                    error_message=str(exc)[:1000],
                    error_traceback=traceback.format_exc(),
                )
                raise
            pubs_emb += pe
            evs_emb += ee
            links_created += lc
            queued_event_ids.update(te)
            queued_person_ids.update(tp)
            emit_pipeline_stage_log(
                pipeline_name,
                "cluster_queued_publications",
                duration_ms=(time.perf_counter() - t_st) * 1000.0,
                stats={
                    "pubs_embedded": pe,
                    "events_embedded": ee,
                    "links_created": lc,
                },
            )

    if cluster_unembedded:
        t_st = time.perf_counter()
        with pipeline_log_context(
            pipeline_name, stage="cluster_unembedded_publications"
        ):
            pipeline_logger.info(
                "Stage cluster_unembedded_publications starting (max_publications=%d)",
                max_publications,
            )
            try:
                pe, ee, lc, te, tp = await _cluster_active_publications(
                    conn,
                    publication_ids=None,
                    lookback_hours=lookback_hours,
                    max_publications=max_publications,
                    min_similarity=0.64,
                    embedder=embedder,
                )
            except Exception as exc:
                emit_pipeline_stage_log(
                    pipeline_name,
                    "cluster_unembedded_publications",
                    status="failed",
                    duration_ms=(time.perf_counter() - t_st) * 1000.0,
                    error_type=type(exc).__name__,
                    error_message=str(exc)[:1000],
                    error_traceback=traceback.format_exc(),
                )
                raise
            pubs_emb += pe
            evs_emb += ee
            links_created += lc
            queued_event_ids.update(te)
            queued_person_ids.update(tp)
            emit_pipeline_stage_log(
                pipeline_name,
                "cluster_unembedded_publications",
                duration_ms=(time.perf_counter() - t_st) * 1000.0,
                stats={
                    "pubs_embedded": pe,
                    "events_embedded": ee,
                    "links_created": lc,
                },
            )

    events_classified = 0
    parent_events_upserted = 0
    subevents_grouped = 0
    if group_parent_events and (
        cluster_unembedded or queued_person_ids or queued_event_ids
    ):
        t_st = time.perf_counter()
        with pipeline_log_context(pipeline_name, stage="group_storylines"):
            pipeline_logger.info(
                "Stage group_storylines starting (queued_people=%d, queued_events=%d)",
                len(queued_person_ids),
                len(queued_event_ids),
            )
            try:
                enc_for_parents = embedder or get_default_embedder()
                (
                    p_stats,
                    p_touched_events,
                    p_touched_people,
                ) = await group_parent_events_sql(
                    conn,
                    event_vector_version=enc_for_parents.event_vector_version,
                    lookback_hours=max(lookback_hours, 168.0),
                    min_parent_subevents=min_parent_subevents,
                    max_events_to_embed=max_events_to_embed
                    if cluster_unembedded
                    else 0,
                    max_people_storylines=max_people_storylines
                    if cluster_unembedded
                    else 0,
                    person_ids=list(queued_person_ids)
                    if (not cluster_unembedded and queued_person_ids)
                    else None,
                    rebuild_storylines=rebuild_storylines and cluster_unembedded,
                    llm_config=storyline_llm_config,
                    embedder=enc_for_parents,
                )
            except Exception as exc:
                emit_pipeline_stage_log(
                    pipeline_name,
                    "group_storylines",
                    status="failed",
                    duration_ms=(time.perf_counter() - t_st) * 1000.0,
                    error_type=type(exc).__name__,
                    error_message=str(exc)[:1000],
                    error_traceback=traceback.format_exc(),
                )
                raise
            events_classified = p_stats.events_classified
            parent_events_upserted = p_stats.parent_events_upserted
            subevents_grouped = p_stats.subevents_linked
            queued_event_ids.update(p_touched_events)
            queued_person_ids.update(p_touched_people)
            emit_pipeline_stage_log(
                pipeline_name,
                "group_storylines",
                duration_ms=(time.perf_counter() - t_st) * 1000.0,
                stats={
                    "events_classified": events_classified,
                    "storylines_upserted": parent_events_upserted,
                    "subevents_grouped": subevents_grouped,
                },
            )

    ev_proj_written = 0
    person_proj_written = 0
    smart_ranks = 0

    if has_proj:
        t_st = time.perf_counter()
        with pipeline_log_context(pipeline_name, stage="entity_projections"):
            if (
                queued_event_ids
                or limit_event_projections > 0
                or queued_person_ids
                or limit_person_projections > 0
            ):
                pipeline_logger.info(
                    "Stage entity_projections starting (events=%d, people=%d)",
                    len(queued_event_ids),
                    len(queued_person_ids),
                )
            try:
                if queued_event_ids:
                    ev_proj_written += await precompute_event_mention_projections(
                        conn, event_ids=list(queued_event_ids)
                    )
                if limit_event_projections > 0:
                    ev_proj_written += await precompute_event_mention_projections(
                        conn, event_ids=None, limit_events=limit_event_projections
                    )

                if queued_person_ids:
                    pw, sr = await precompute_person_feed_projections(
                        conn, person_ids=list(queued_person_ids)
                    )
                    person_proj_written += pw
                    smart_ranks += sr
                if limit_person_projections > 0:
                    pw, sr = await precompute_person_feed_projections(
                        conn, person_ids=None, limit_people=limit_person_projections
                    )
                    person_proj_written += pw
                    smart_ranks += sr
            except Exception as exc:
                emit_pipeline_stage_log(
                    pipeline_name,
                    "entity_projections",
                    status="failed",
                    duration_ms=(time.perf_counter() - t_st) * 1000.0,
                    error_type=type(exc).__name__,
                    error_message=str(exc)[:1000],
                    error_traceback=traceback.format_exc(),
                )
                raise
            if ev_proj_written > 0 or person_proj_written > 0:
                emit_pipeline_stage_log(
                    pipeline_name,
                    "entity_projections",
                    duration_ms=(time.perf_counter() - t_st) * 1000.0,
                    stats={
                        "event_projections": ev_proj_written,
                        "person_projections": person_proj_written,
                        "smart_ranks": smart_ranks,
                    },
                )

    if queue_ids and has_queue:
        now_done = datetime.now(UTC).replace(tzinfo=None)
        await conn.execute(
            "UPDATE dirty_work_queue SET processed_at = $2 WHERE id = ANY($1::uuid[])",
            queue_ids,
            now_done,
        )

    # Refresh batch-materialized homepage feed pages (`person_feed_scope_rank` + `meta`)
    feed_scope_written = 0
    should_refresh_scopes = bool(
        force_refresh_feed_scopes
        or cluster_unembedded
        or queued_person_ids
        or queued_event_ids
        or run_media_sync
        or rebuild_storylines
    )
    if not should_refresh_scopes:
        has_scope_meta = bool(
            await conn.fetchval(
                "SELECT COUNT(*) = 1 FROM information_schema.tables "
                "WHERE table_name = 'person_feed_scope_meta'"
            )
        )
        if has_scope_meta:
            oldest_meta = await conn.fetchval(
                "SELECT MIN(updated_at) FROM person_feed_scope_meta"
            )
            meta_cnt = int(
                await conn.fetchval("SELECT COUNT(*) FROM person_feed_scope_meta") or 0
            )
            if (
                meta_cnt < len(FEED_SCOPE_COUNTRIES)
                or oldest_meta is None
                or oldest_meta
                < datetime.now(UTC).replace(tzinfo=None) - timedelta(minutes=15)
            ):
                should_refresh_scopes = True

    if should_refresh_scopes:
        t_st = time.perf_counter()
        with pipeline_log_context(pipeline_name, stage="feed_scope_rankings"):
            pipeline_logger.info("Stage feed_scope_rankings starting")
            try:
                feed_scope_written = await precompute_person_feed_scope_rankings(
                    conn,
                    top_n_per_scope=600,
                    max_events_per_person=3,
                    force_refresh_projections=bool(rebuild_storylines),
                )
            except Exception as exc:
                emit_pipeline_stage_log(
                    pipeline_name,
                    "feed_scope_rankings",
                    status="failed",
                    duration_ms=(time.perf_counter() - t_st) * 1000.0,
                    error_type=type(exc).__name__,
                    error_message=str(exc)[:1000],
                    error_traceback=traceback.format_exc(),
                )
                raise
            emit_pipeline_stage_log(
                pipeline_name,
                "feed_scope_rankings",
                duration_ms=(time.perf_counter() - t_st) * 1000.0,
                stats={"feed_scope_rows_written": feed_scope_written},
            )

    # Refresh 1-row `admin_overview_projection` so `/api/admin/overview` stays <15ms
    should_refresh_admin = bool(should_refresh_scopes or run_media_sync)
    if not should_refresh_admin:
        has_admin_proj = bool(
            await conn.fetchval(
                "SELECT COUNT(*) = 1 FROM information_schema.tables "
                "WHERE table_name = 'admin_overview_projection'"
            )
        )
        if has_admin_proj:
            admin_ts = await conn.fetchval(
                "SELECT updated_at FROM admin_overview_projection WHERE id = 1"
            )
            if admin_ts is None or admin_ts < datetime.now(UTC).replace(
                tzinfo=None
            ) - timedelta(minutes=15):
                should_refresh_admin = True
    if should_refresh_admin:
        t_st = time.perf_counter()
        with pipeline_log_context(pipeline_name, stage="admin_overview_projection"):
            try:
                refreshed_admin = await precompute_admin_overview_projection(conn)
            except Exception as exc:
                emit_pipeline_stage_log(
                    pipeline_name,
                    "admin_overview_projection",
                    status="failed",
                    duration_ms=(time.perf_counter() - t_st) * 1000.0,
                    error_type=type(exc).__name__,
                    error_message=str(exc)[:1000],
                    error_traceback=traceback.format_exc(),
                )
                raise
            if refreshed_admin:
                emit_pipeline_stage_log(
                    pipeline_name,
                    "admin_overview_projection",
                    duration_ms=(time.perf_counter() - t_st) * 1000.0,
                    stats={"refreshed": True},
                )

    duration_ms = round((time.perf_counter() - t0) * 1000.0, 2)
    stats = PrecomputeStats(
        queue_items_drained=len(queue_ids),
        media_ratings_applied=media_applied,
        publications_embedded=pubs_emb,
        events_embedded=evs_emb,
        event_links_created=links_created,
        events_classified=events_classified,
        parent_events_upserted=parent_events_upserted,
        subevents_grouped=subevents_grouped,
        event_projections_written=ev_proj_written,
        person_projections_written=person_proj_written,
        smart_ranks_updated=smart_ranks,
        feed_scope_rows_written=feed_scope_written,
        duration_ms=duration_ms,
    )
    if record_run:
        await finish_pipeline_run_sql(
            conn,
            run_id,
            pipeline_name=pipeline_name,
            status="succeeded",
            duration_ms=duration_ms,
            summary=asdict(stats),
        )
    return stats
