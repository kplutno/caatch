"""3-Tier Hybrid Article Link Extractor (Tier 0 Clean+SimHash -> Tier 1 Local -> Tier 2 LLM)."""

import hashlib
import html
import json
import re
import unicodedata
from datetime import UTC, datetime
from typing import Any
from urllib.parse import urlparse

from caatch_pipelines.extraction.models import (
    CleanedArticle,
    EntityKind,
    ExtractedEntity,
    ExtractedRelation,
    ExtractionConfig,
    ExtractionResult,
)
from caatch_pipelines.extraction.providers import (
    LLMExtractorProvider,
    build_llm_provider,
)
from caatch_pipelines.schemas import is_allowed_connection

_SCRIPT_STYLE_RE = re.compile(
    r"<(script|style|nav|header|footer|aside|noscript)\b[^>]*>.*?</\1>",
    re.IGNORECASE | re.DOTALL,
)
_JSONLD_RE = re.compile(
    r'<script[^>]+type=["\']application/ld\+json["\'][^>]*>(.*?)</script>',
    re.IGNORECASE | re.DOTALL,
)
_META_TAG_RE = re.compile(r"<meta\s+([^>]+)>", re.IGNORECASE)
_META_ATTR_RE = re.compile(r'(\w+)\s*=\s*["\']([^"\']+)["\']')
_P_TAG_RE = re.compile(r"<p\b[^>]*>(.*?)</p>", re.IGNORECASE | re.DOTALL)
_TITLE_TAG_RE = re.compile(r"<title[^>]*>(.*?)</title>", re.IGNORECASE | re.DOTALL)
_HTML_TAG_RE = re.compile(r"<[^>]+>")
_WS_RE = re.compile(r"\s+")
_TOKEN_RE = re.compile(r"[a-z0-9]{3,}")

# Appositive political title patterns (zero-cost Tier-1 MEMBER_OF extraction)
_ROLE_PATTERNS: tuple[tuple[re.Pattern[str], str, str], ...] = (
    (
        re.compile(
            r"\b(?:Polish\s+)?Prime\s+Minister\s+([A-Z][\w'-]+\s+[A-Z][\w'-]+)",
            re.UNICODE,
        ),
        "Government",
        "Prime Minister",
    ),
    (
        re.compile(
            r"\b(?:U\.S\.|US|United\s+States)\s+Secretary\s+of\s+State\s+([A-Z][\w'-]+\s+[A-Z][\w'-]+)",
            re.UNICODE,
        ),
        "U.S. Department of State",
        "Secretary of State",
    ),
    (
        re.compile(
            r"\bNATO\s+Secretary\s+General\s+([A-Z][\w'-]+\s+[A-Z][\w'-]+)",
            re.UNICODE,
        ),
        "NATO",
        "Secretary General",
    ),
    (
        re.compile(
            r"\bEuropean\s+Commission\s+President\s+([A-Z][\w'-]+\s+(?:von\s+der\s+)?[A-Z][\w'-]+)",
            re.UNICODE,
        ),
        "European Commission",
        "President",
    ),
    (
        re.compile(
            r"\bEuropean\s+Parliament\s+President\s+([A-Z][\w'-]+\s+[A-Z][\w'-]+)",
            re.UNICODE,
        ),
        "European Parliament",
        "President",
    ),
)

_MEETING_VERB_RE = re.compile(
    r"\b(met|meets|addressed|attended|signed|visited|hosted|concluded|announced)\b",
    re.IGNORECASE,
)


def _fold_ascii(text: str) -> str:
    return (
        unicodedata.normalize("NFKD", text)
        .encode("ascii", "ignore")
        .decode("ascii")
        .lower()
    )


def normalize_text_key(text: str) -> str:
    """Normalize an entity or title string for diacritic-insensitive matching."""
    return re.sub(r"[^a-z0-9]+", " ", _fold_ascii(text)).strip()


def _publisher_from_url(url: str) -> str:
    try:
        host = (urlparse(url).netloc or "").lower().removeprefix("www.")
    except ValueError:
        return "Web"
    known = {
        "reuters.com": "Reuters",
        "apnews.com": "Associated Press",
        "bbc.com": "BBC",
        "bbc.co.uk": "BBC",
        "politico.eu": "Politico Europe",
        "politico.com": "Politico",
        "euractiv.com": "Euractiv",
        "euronews.com": "Euronews",
        "notesfrompoland.com": "Notes from Poland",
        "tvn24.pl": "TVN24",
        "europarl.europa.eu": "European Parliament",
        "consilium.europa.eu": "Council of the EU",
        "ec.europa.eu": "European Commission",
    }
    return known.get(host, host or "Web")


def _parse_iso_datetime(raw: str | None) -> datetime | None:
    if not raw or not isinstance(raw, str):
        return None
    try:
        dt = datetime.fromisoformat(raw.strip())
        if dt.tzinfo is not None:
            dt = dt.astimezone(UTC).replace(tzinfo=None)
        return dt
    except ValueError:
        return None


def compute_simhash(text: str) -> int:
    """Compute a deterministic 64-bit SimHash fingerprint for near-duplicate wire detection."""
    tokens = _TOKEN_RE.findall(_fold_ascii(text))
    if not tokens:
        return 0
    weights = [0] * 64
    for tok in tokens:
        digest = int.from_bytes(
            hashlib.blake2b(tok.encode("utf-8"), digest_size=8).digest(), "big"
        )
        for bit in range(64):
            if digest & (1 << bit):
                weights[bit] += 1
            else:
                weights[bit] -= 1
    fingerprint = 0
    for bit, total in enumerate(weights):
        if total > 0:
            fingerprint |= 1 << bit
    return fingerprint


def hamming_distance(a: int, b: int) -> int:
    """Return Hamming bit distance between two 64-bit SimHash integers."""
    return (a ^ b).bit_count()


def _extract_jsonld_metadata(raw_html: str) -> dict[str, Any]:
    """Extract headline, datePublished, dateModified, author from schema.org JSON-LD."""
    for match in _JSONLD_RE.finditer(raw_html):
        try:
            payload = json.loads(match.group(1).strip())
        except json.JSONDecodeError:
            continue
        candidates = payload if isinstance(payload, list) else [payload]
        for node in candidates:
            if not isinstance(node, dict):
                continue
            if "@graph" in node and isinstance(node["@graph"], list):
                candidates.extend(
                    item for item in node["@graph"] if isinstance(item, dict)
                )
            node_type = str(node.get("@type") or "")
            if any(
                t in node_type
                for t in (
                    "NewsArticle",
                    "Article",
                    "ReportageNewsArticle",
                    "BlogPosting",
                )
            ):
                return node
    return {}


def _extract_meta_tags(raw_html: str) -> dict[str, str]:
    tags: dict[str, str] = {}
    for match in _META_TAG_RE.finditer(raw_html):
        attrs = {k.lower(): v for k, v in _META_ATTR_RE.findall(match.group(1))}
        key = (attrs.get("property") or attrs.get("name") or "").lower()
        val = attrs.get("content")
        if key and val:
            tags[key] = html.unescape(val.strip())
    return tags


def extract_clean_article(
    *,
    url: str,
    raw_html_or_text: str,
    title_hint: str | None = None,
    published_hint: datetime | None = None,
    max_lead_paragraphs: int = 4,
    max_lead_chars: int = 2200,
) -> CleanedArticle:
    """Tier 0: Extract clean lead prose, schema.org dates, and SimHash from HTML or text."""
    is_html = "<" in raw_html_or_text and ">" in raw_html_or_text
    jsonld = _extract_jsonld_metadata(raw_html_or_text) if is_html else {}
    metas = _extract_meta_tags(raw_html_or_text) if is_html else {}

    title = (
        str(jsonld.get("headline") or "").strip()
        or metas.get("og:title")
        or title_hint
        or ""
    )
    if not title and is_html:
        t_match = _TITLE_TAG_RE.search(raw_html_or_text)
        if t_match:
            title = _WS_RE.sub(" ", html.unescape(t_match.group(1))).strip()

    published_at = (
        _parse_iso_datetime(str(jsonld.get("datePublished") or ""))
        or _parse_iso_datetime(metas.get("article:published_time"))
        or published_hint
    )
    modified_at = _parse_iso_datetime(
        str(jsonld.get("dateModified") or "")
    ) or _parse_iso_datetime(metas.get("article:modified_time"))
    if modified_at and published_at and modified_at <= published_at:
        modified_at = None

    author_raw = jsonld.get("author")
    author: str | None = None
    if isinstance(author_raw, dict) and author_raw.get("name"):
        author = str(author_raw["name"]).strip()
    elif (
        isinstance(author_raw, list) and author_raw and isinstance(author_raw[0], dict)
    ):
        author = str(author_raw[0].get("name") or "").strip() or None

    if is_html:
        stripped = _SCRIPT_STYLE_RE.sub(" ", raw_html_or_text)
        paragraphs = [
            _WS_RE.sub(" ", html.unescape(_HTML_TAG_RE.sub(" ", m.group(1)))).strip()
            for m in _P_TAG_RE.finditer(stripped)
        ]
        paragraphs = [p for p in paragraphs if len(p) >= 35]
        if not paragraphs:
            fallback = _WS_RE.sub(
                " ", html.unescape(_HTML_TAG_RE.sub(" ", stripped))
            ).strip()
            paragraphs = [fallback] if fallback else []
    else:
        paragraphs = [
            _WS_RE.sub(" ", p).strip()
            for p in raw_html_or_text.splitlines()
            if p.strip()
        ]

    lead_text = "\n\n".join(paragraphs[:max_lead_paragraphs])[:max_lead_chars]
    simhash = compute_simhash(f"{title} {lead_text}")

    return CleanedArticle(
        url=url,
        title=title or "Untitled article",
        lead_text=lead_text,
        publisher=_publisher_from_url(url),
        published_at=published_at,
        modified_at=modified_at,
        author=author,
        simhash=simhash,
    )


class LocalRuleExtractor:
    """Tier 1: Zero-cost deterministic dictionary linker + political role rule extractor."""

    def __init__(
        self,
        known_entities: dict[tuple[str, str], tuple[str, str]] | None = None,
    ) -> None:
        """Accept `(entity_type, normalized_name) -> (canonical_id, display_name)`."""
        self._known = known_entities or {}

    def extract(
        self, article: CleanedArticle
    ) -> tuple[list[ExtractedEntity], list[ExtractedRelation]]:
        """Detect known entities and extract high-confidence role & co-occurrence links."""
        full_text = f"{article.title}\n{article.lead_text}"
        folded = f" {re.sub(r'[^a-z0-9]+', ' ', _fold_ascii(full_text))} "

        entities: list[ExtractedEntity] = []
        seen: set[tuple[str, str]] = set()

        # 1. Fast dictionary matching against canonical graph entities
        for (etype, norm_name), (cid, display_name) in self._known.items():
            if len(norm_name) < 5 or (etype == "person" and " " not in norm_name):
                continue
            if f" {norm_name} " in folded:
                key = (etype, norm_name)
                if key not in seen:
                    seen.add(key)
                    entities.append(
                        ExtractedEntity(
                            name=display_name,
                            entity_type=etype,  # type: ignore[arg-type]
                            canonical_id=cid,
                            confidence=0.92,
                        )
                    )

        relations: list[ExtractedRelation] = []
        rel_seen: set[tuple[str, str, str]] = set()

        # 2. Political role appositives (e.g. "NATO Secretary General Mark Rutte")
        for pattern, org_name, role_desc in _ROLE_PATTERNS:
            for match in pattern.finditer(full_text):
                person_name = match.group(1).strip()
                evidence = match.group(0).strip()
                p_norm = normalize_text_key(person_name)
                if ("person", p_norm) not in seen:
                    seen.add(("person", p_norm))
                    known_hit = self._known.get(("person", p_norm))
                    person_cid: str | None = known_hit[0] if known_hit else None
                    entities.append(
                        ExtractedEntity(
                            name=person_name,
                            entity_type="person",
                            canonical_id=person_cid,
                            confidence=0.9,
                        )
                    )
                if org_name != "Government":
                    o_norm = normalize_text_key(org_name)
                    if ("organization", o_norm) not in seen:
                        seen.add(("organization", o_norm))
                        known_org = self._known.get(("organization", o_norm))
                        ocid: str | None = known_org[0] if known_org else None
                        entities.append(
                            ExtractedEntity(
                                name=org_name,
                                entity_type="organization",
                                canonical_id=ocid,
                                confidence=0.9,
                            )
                        )
                    rkey = (p_norm, "MEMBER_OF", o_norm)
                    if rkey not in rel_seen:
                        rel_seen.add(rkey)
                        relations.append(
                            ExtractedRelation(
                                source_name=person_name,
                                source_type="person",
                                label="MEMBER_OF",
                                target_name=org_name,
                                target_type="organization",
                                description=role_desc,
                                evidence=evidence,
                                confidence=0.88,
                                ongoing=True,
                            )
                        )

        # 3. Co-occurrence with meeting/action verbs -> link known people to article headline event
        people = [e for e in entities if e.entity_type == "person"]
        places = [e for e in entities if e.entity_type == "place"]
        if people and _MEETING_VERB_RE.search(full_text):
            event_name = article.title[:180]
            e_norm = normalize_text_key(event_name)
            for person in people[:5]:
                rkey = (normalize_text_key(person.name), "ATTENDED", e_norm)
                if rkey not in rel_seen:
                    rel_seen.add(rkey)
                    relations.append(
                        ExtractedRelation(
                            source_name=person.name,
                            source_type="person",
                            label="ATTENDED",
                            target_name=event_name,
                            target_type="event",
                            description="Mentioned in event coverage",
                            evidence=article.title[:200],
                            confidence=0.72,
                        )
                    )
            for place in places[:2]:
                rkey = (e_norm, "LOCATED_IN", normalize_text_key(place.name))
                if rkey not in rel_seen:
                    rel_seen.add(rkey)
                    relations.append(
                        ExtractedRelation(
                            source_name=event_name,
                            source_type="event",
                            label="LOCATED_IN",
                            target_name=place.name,
                            target_type="place",
                            description="Event location",
                            evidence=article.title[:200],
                            confidence=0.75,
                        )
                    )

        return entities, relations


def _is_evidence_grounded(evidence: str, article: CleanedArticle) -> bool:
    """Verify an LLM evidence snippet is grounded in the article's title or lead text."""
    ev_tokens = _TOKEN_RE.findall(_fold_ascii(evidence))
    if not ev_tokens:
        return False
    corpus_tokens = set(
        _TOKEN_RE.findall(_fold_ascii(f"{article.title} {article.lead_text}"))
    )
    overlap = sum(1 for tok in ev_tokens if tok in corpus_tokens)
    return (overlap / len(ev_tokens)) >= 0.70


class ArticleLinkExtractor:
    """Orchestrates the 3-tier funnel with an exchangeable Tier-2 LLM provider."""

    def __init__(
        self,
        config: ExtractionConfig,
        *,
        known_entities: dict[tuple[str, str], tuple[str, str]] | None = None,
        llm_provider: LLMExtractorProvider | None = None,
    ) -> None:
        self._cfg = config
        self._tier1 = LocalRuleExtractor(known_entities=known_entities)
        self._llm = llm_provider or build_llm_provider(config.llm)
        self._seen_simhashes: list[int] = []

    @property
    def provider_name(self) -> str:
        return self._llm.name

    async def aclose(self) -> None:
        await self._llm.aclose()

    def _is_wire_duplicate(self, simhash: int) -> bool:
        if simhash == 0:
            return False
        for prev in self._seen_simhashes:
            if hamming_distance(simhash, prev) <= self._cfg.simhash_max_hamming:
                return True
        self._seen_simhashes.append(simhash)
        return False

    async def extract_article(
        self,
        *,
        url: str,
        raw_html_or_text: str,
        title_hint: str | None = None,
        published_hint: datetime | None = None,
        force_llm: bool = False,
    ) -> ExtractionResult:
        """Run Tier 0 -> Tier 1 -> optional Tier 2 LLM extraction on one article."""
        article = extract_clean_article(
            url=url,
            raw_html_or_text=raw_html_or_text,
            title_hint=title_hint,
            published_hint=published_hint,
            max_lead_paragraphs=self._cfg.max_lead_paragraphs,
            max_lead_chars=self._cfg.max_lead_chars,
        )

        # Tier 0 gate: skip syndicated near-duplicate wire articles
        if not force_llm and self._is_wire_duplicate(article.simhash):
            return ExtractionResult(
                article=article,
                tier_used="tier0_dedup",
                provider_name=self._llm.name,
                is_wire_duplicate=True,
            )

        # Tier 1: zero-cost local dictionary + political-role extraction
        t1_entities, t1_relations = self._tier1.extract(article)
        max_t1_conf = max((r.confidence for r in t1_relations), default=0.0)

        should_call_llm = self._llm.name != "none" and (
            force_llm
            or not t1_relations
            or max_t1_conf < self._cfg.tier1_min_confidence_to_skip_llm
        )
        if not should_call_llm:
            return ExtractionResult(
                article=article,
                tier_used="tier1_local",
                provider_name=self._llm.name,
                entities=tuple(t1_entities),
                relations=tuple(t1_relations),
            )

        # Tier 2: exchangeable LLM provider with strict grounding & domain validation
        llm_entities, llm_relations = await self._llm.extract(article, t1_entities)

        merged_entities: dict[tuple[EntityKind, str], ExtractedEntity] = {
            (e.entity_type, normalize_text_key(e.name)): e for e in t1_entities
        }
        for ent in llm_entities:
            merged_entities.setdefault(
                (ent.entity_type, normalize_text_key(ent.name)), ent
            )

        merged_relations: dict[tuple[str, str, str], ExtractedRelation] = {
            (
                normalize_text_key(r.source_name),
                r.label,
                normalize_text_key(r.target_name),
            ): r
            for r in t1_relations
        }
        for rel in llm_relations:
            if not is_allowed_connection(rel.source_type, rel.label, rel.target_type):
                continue
            if self._cfg.require_grounded_evidence and not _is_evidence_grounded(
                rel.evidence, article
            ):
                continue
            rkey = (
                normalize_text_key(rel.source_name),
                rel.label,
                normalize_text_key(rel.target_name),
            )
            existing = merged_relations.get(rkey)
            if existing is None or rel.confidence > existing.confidence:
                merged_relations[rkey] = rel

        est_tokens = max(1, (len(article.title) + len(article.lead_text)) // 4 + 180)
        return ExtractionResult(
            article=article,
            tier_used="tier2_llm",
            provider_name=self._llm.name,
            entities=tuple(merged_entities.values()),
            relations=tuple(merged_relations.values()),
            raw_llm_tokens_est=est_tokens,
        )
