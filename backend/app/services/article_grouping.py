"""Group identical or syndicated articles shared across different pages/outlets.

News wires (PAP, Reuters, AFP, AP, DPA) and syndicated desks frequently publish the
exact same story across 5-15 different portals with minor title affixes (e.g.
`"PILNE: ..."`, `"... - Onet Wiadomości"`, `"... | Reuters"`) or tracking query
parameters. This module folds those cross-page copies into one canonical article
while preserving clickable links to every page where the article appeared.
"""

from __future__ import annotations

import re
import unicodedata
from collections import defaultdict
from datetime import datetime
from urllib.parse import parse_qsl, urlencode, urlparse, urlunparse

from app.models.person import ArticleCopyRead, WeightedConnectionRead
from app.services.event_clustering_pipeline import (
    build_hybrid_embedding,
    cosine_similarity,
)

_LATIN_TRANSLIT = str.maketrans(
    {
        "ł": "l",
        "Ł": "L",
        "đ": "d",
        "Đ": "D",
        "ø": "o",
        "Ø": "O",
        "ß": "ss",
    }
)

_TRACKING_PARAM_PREFIXES = ("utm_", "fbclid", "gclid", "mc_", "ocid", "smid", "ref")
_LEADING_WIRE_TAG_RE = re.compile(
    r"^(?:\[(?:zdj[eę]cia|wideo|video|live|aktualizacja|relacja|opinia|analiza)\]\s*|"
    r"(?:pilne|breaking|na\s+[zż]ywo|aktualizacja|update\s*\d*|exclusive|live|watch)\s*[:\-–—]\s*)+",
    re.IGNORECASE,
)
_TRAILING_OUTLET_RE = re.compile(
    r"\s+(?:[|\u2014\u2013]|-(?=\s+[A-ZĄĆĘŁŃÓŚŹŻ]))\s+[^|\u2014\u2013-]{2,42}$"
)
_WORD_RE = re.compile(r"[a-z0-9]{3,}")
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
        "oraz",
        "przez",
        "dla",
        "pod",
        "nad",
        "jest",
        "bedzie",
        "ktory",
        "ktora",
        "und",
        "der",
        "die",
        "das",
        "von",
        "mit",
        "des",
        "les",
        "pour",
        "avec",
        "dans",
        "del",
        "los",
        "las",
        "por",
        "con",
    }
)


def canonicalize_article_url(url: str | None) -> str | None:
    """Normalize a URL for cross-page duplicate detection (strip tracking params & mobile prefixes)."""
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
    kept_params = [
        (k, v)
        for k, v in parse_qsl(parsed.query, keep_blank_values=False)
        if not any(k.lower().startswith(p) for p in _TRACKING_PARAM_PREFIXES)
    ]
    kept_params.sort()
    query = urlencode(kept_params)
    return urlunparse(("", host, path, "", query, "")).lstrip("/")


def _fold_ascii(text: str) -> str:
    trans = text.translate(_LATIN_TRANSLIT)
    decomposed = unicodedata.normalize("NFKD", trans)
    return "".join(ch for ch in decomposed if not unicodedata.combining(ch)).lower()


def normalize_article_headline(title: str | None) -> str:
    """Produce a clean, outlet-stripped, accent-folded headline fingerprint."""
    if not title:
        return ""
    cleaned = title.strip()
    cleaned = _LEADING_WIRE_TAG_RE.sub("", cleaned)
    # Strip trailing outlet suffix only if the remaining headline stays meaningful
    stripped = _TRAILING_OUTLET_RE.sub("", cleaned)
    if len(stripped) >= 18:
        cleaned = stripped
    folded = _fold_ascii(cleaned)
    folded = re.sub(r"[^a-z0-9\s]", " ", folded)
    return re.sub(r"\s+", " ", folded).strip()


def _headline_tokens(norm_headline: str) -> set[str]:
    return {w for w in _WORD_RE.findall(norm_headline) if w not in _STOPWORDS}


def _mention_timestamp(item: WeightedConnectionRead) -> datetime | None:
    return (
        item.counterpart_published_at
        or item.counterpart_occurred_at
        or item.effective_at
    )


def _article_copy_label(item: WeightedConnectionRead) -> str:
    if item.counterpart_publisher and item.counterpart_publisher.strip():
        return item.counterpart_publisher.strip()
    url = item.counterpart_url or (item.sources[0].url if item.sources else None)
    if url:
        host = (urlparse(url).netloc or "").lower()
        for prefix in ("www.", "m.", "amp."):
            host = host.removeprefix(prefix)
        if host:
            return host
    return "Source"


def _canonical_sort_key(item: WeightedConnectionRead) -> tuple[float, float, int]:
    """Prefer highest corroborated weight, then earliest publish time, then cleanest title."""
    ts = _mention_timestamp(item)
    # Earlier publication gets a slightly higher tie-breaker (negative epoch)
    ts_tie = -ts.timestamp() if ts is not None else float("-inf")
    return (round(item.weight, 4), ts_tie, len(item.counterpart_name or ""))


def group_article_mentions(
    mentions: list[WeightedConnectionRead],
    *,
    max_time_gap_hours: float = 48.0,
    min_token_jaccard: float = 0.72,
    min_lexical_cosine: float = 0.80,
) -> list[WeightedConnectionRead]:
    """Fold identical or syndicated cross-page articles into one canonical entry per story.

    Two mentions belong to the same article group when any of these hold:
    1. Same canonical URL (ignoring `www.`/`m.`/`amp.` prefixes and UTM/tracking params).
    2. Exact same normalized headline fingerprint (len >= 18 chars) after stripping wire
       prefixes (`PILNE:`, `BREAKING:`) and outlet suffixes (`- Onet`, `| Reuters`).
    3. Near-identical headline within `max_time_gap_hours`: token Jaccard >= 0.72 AND
       128-dim lexical embedding cosine >= 0.80.
    """
    if len(mentions) <= 1:
        return mentions

    n = len(mentions)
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

    canon_urls: list[str | None] = []
    norm_titles: list[str] = []
    token_sets: list[set[str]] = []
    timestamps: list[datetime | None] = []
    lex_vecs: dict[int, list[float]] = {}

    by_url: dict[str, int] = {}
    by_norm_title: dict[str, int] = {}
    by_token: dict[str, list[int]] = defaultdict(list)

    for idx, item in enumerate(mentions):
        url = item.counterpart_url or (item.sources[0].url if item.sources else None)
        curl = canonicalize_article_url(url)
        ntitle = normalize_article_headline(item.counterpart_name)
        toks = _headline_tokens(ntitle)
        ts = _mention_timestamp(item)

        canon_urls.append(curl)
        norm_titles.append(ntitle)
        token_sets.append(toks)
        timestamps.append(ts)

        if curl:
            prev = by_url.get(curl)
            if prev is not None:
                _union(prev, idx)
            else:
                by_url[curl] = idx

        if len(ntitle) >= 18:
            prev_t = by_norm_title.get(ntitle)
            if prev_t is not None:
                prev_ts = timestamps[prev_t]
                if (
                    ts is None
                    or prev_ts is None
                    or abs((ts - prev_ts).total_seconds()) / 3600.0
                    <= max_time_gap_hours * 2
                ):
                    _union(prev_t, idx)
            else:
                by_norm_title[ntitle] = idx

        for tok in toks:
            if len(by_token[tok]) < 80:
                by_token[tok].append(idx)

    # Near-duplicate wire reprint check using inverted token blocking
    def _get_lex_vec(i: int) -> list[float]:
        vec = lex_vecs.get(i)
        if vec is None:
            vec, _ = build_hybrid_embedding(
                title=norm_titles[i],
                description=None,
                country_code=None,
                timestamp=None,
                linked_entity_ids=(),
            )
            lex_vecs[i] = vec
        return vec

    for idx in range(n):
        toks_a = token_sets[idx]
        if len(toks_a) < 4:
            continue
        overlap_counts: dict[int, int] = defaultdict(int)
        for tok in toks_a:
            for other in by_token.get(tok, ()):
                if other > idx:
                    overlap_counts[other] += 1

        ts_a = timestamps[idx]
        for other, shared in overlap_counts.items():
            if _find(idx) == _find(other):
                continue
            if shared < 3:
                continue
            toks_b = token_sets[other]
            if len(toks_b) < 4:
                continue
            ts_b = timestamps[other]
            if ts_a is not None and ts_b is not None:
                gap_h = abs((ts_a - ts_b).total_seconds()) / 3600.0
                if gap_h > max_time_gap_hours:
                    continue
            union_sz = len(toks_a | toks_b)
            jacc = (shared / union_sz) if union_sz else 0.0
            if jacc < min_token_jaccard:
                continue
            if (
                cosine_similarity(_get_lex_vec(idx), _get_lex_vec(other))
                >= min_lexical_cosine
            ):
                _union(idx, other)

    # Collect groups preserving the original order of the best representative
    groups: dict[int, list[int]] = defaultdict(list)
    for idx in range(n):
        groups[_find(idx)].append(idx)

    grouped_results: list[tuple[int, WeightedConnectionRead]] = []
    for member_indices in groups.values():
        members = [mentions[i] for i in member_indices]
        if len(members) == 1:
            grouped_results.append((member_indices[0], members[0]))
            continue

        canonical = max(members, key=_canonical_sort_key)
        canonical_url = canonicalize_article_url(
            canonical.counterpart_url
            or (canonical.sources[0].url if canonical.sources else None)
        )
        seen_keys: set[tuple[str, str]] = {
            (_article_copy_label(canonical).lower(), canonical_url or "")
        }

        also_on: list[ArticleCopyRead] = []
        merged_sources = list(canonical.sources)
        seen_src_urls = {s.url for s in merged_sources}

        for member in members:
            if member.counterpart_id == canonical.counterpart_id:
                continue
            m_url = member.counterpart_url or (
                member.sources[0].url if member.sources else None
            )
            m_curl = canonicalize_article_url(m_url) or ""
            m_pub = _article_copy_label(member)
            dedup_key = (m_pub.lower(), m_curl)
            if dedup_key not in seen_keys:
                seen_keys.add(dedup_key)
                also_on.append(
                    ArticleCopyRead(
                        publication_id=member.counterpart_id,
                        title=member.counterpart_name,
                        publisher=m_pub,
                        url=m_url,
                        published_at=_mention_timestamp(member),
                    )
                )
            for src in member.sources:
                if src.url not in seen_src_urls and len(merged_sources) < 6:
                    seen_src_urls.add(src.url)
                    merged_sources.append(src)

        also_on.sort(key=lambda c: ((c.publisher or "").lower(), c.title.lower()))
        first_pos = min(member_indices)
        updated = canonical.model_copy(
            update={
                "also_published_on": also_on,
                "article_copies_count": 1 + len(also_on),
                "sources": merged_sources[:6],
            }
        )
        grouped_results.append((first_pos, updated))

    grouped_results.sort(key=lambda pair: pair[0])
    return [item for _, item in grouped_results]
