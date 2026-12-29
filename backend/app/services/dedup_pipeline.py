"""Smart context-aware Entity Deduplication Pipeline (People, Events, Places, Orgs).

Uses O(N) candidate blocking + multi-signal context comparison (diacritic-folded
name similarity, graph/neighbor overlap, description similarity, geo proximity,
and temporal compatibility with strict safety vetoes) to safely merge duplicates
while preserving every provenance link and connection.
"""

import math
import re
import time
import unicodedata
import uuid
from collections import defaultdict
from dataclasses import dataclass, field
from datetime import timedelta
from difflib import SequenceMatcher

from sqlalchemy import delete, or_
from sqlmodel import col, select
from sqlmodel.ext.asyncio.session import AsyncSession

from app.models.connection import Connection
from app.models.entity import Entity, EntityType
from app.models.resilience import EntityAlias
from app.models.source import SourceReference
from app.services.enrichment_pipeline import is_non_human_description
from app.services.publication_engine import canonicalize_publication_url
from app.services.weight_pipeline import run_link_weight_pipeline

_NON_ALNUM_RE = re.compile(r"[^a-z0-9]+")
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
        "ð": "d",
        "Ð": "D",
        "þ": "th",
        "Þ": "TH",
    }
)
_PERSON_TITLES: frozenset[str] = frozenset(
    {
        "president",
        "prezydent",
        "prime",
        "premier",
        "minister",
        "marszalek",
        "posel",
        "senator",
        "rep",
        "representative",
        "governor",
        "gov",
        "chancellor",
        "justice",
        "king",
        "queen",
        "prince",
        "princess",
        "lord",
        "lady",
        "sir",
        "dr",
        "mr",
        "mrs",
        "ms",
        "pan",
        "pani",
        "prof",
        "gen",
        "general",
    }
)
_STOPWORDS: frozenset[str] = frozenset(
    {
        "the",
        "of",
        "and",
        "in",
        "to",
        "for",
        "on",
        "at",
        "by",
        "with",
        "from",
        "a",
        "an",
        "as",
        "is",
        "was",
        "are",
        "were",
        "be",
        "that",
        "this",
        "it",
        "or",
        "his",
        "her",
        "their",
        "its",
        "about",
        "over",
        "after",
        "into",
        "between",
    }
)
_PLACE_ALIASES: dict[str, str] = {
    "warszawa": "warsaw",
    "krakow": "krakow",
    "gdansk": "gdansk",
    "bruxelles": "brussels",
    "brussel": "brussels",
    "munchen": "munich",
    "koln": "cologne",
    "wien": "vienna",
    "roma": "rome",
    "milano": "milan",
    "moskva": "moscow",
    "kyiv": "kyiv",
    "kiev": "kyiv",
    "washington d c": "washington",
    "washington dc": "washington",
    "united states of america": "united states",
    "estados unidos": "united states",
    "los estados unidos": "united states",
    "etats unis": "united states",
    "vereinigte staaten": "united states",
    "stany zjednoczone": "united states",
    "stati uniti": "united states",
    "u s": "united states",
    "u s a": "united states",
    "usa": "united states",
    "uk": "united kingdom",
    "great britain": "united kingdom",
    "reino unido": "united kingdom",
    "royaume uni": "united kingdom",
    "wielka brytania": "united kingdom",
    "regno unito": "united kingdom",
    "rzeczpospolita polska": "poland",
    "polska": "poland",
    "czech republic": "czechia",
}


_NON_PERSON_EXACT: frozenset[str] = frozenset(
    {
        "los angeles",
        "los angele",
        "los cabos",
        "las vegas",
        "san francisco",
        "san diego",
        "san antonio",
        "san jose",
        "santa fe",
        "santa monica",
        "new york",
        "new jersey",
        "new mexico",
        "new orleans",
        "north carolina",
        "south carolina",
        "west virginia",
        "rhode island",
        "el paso",
        "el cajon",
        "el capitan",
        "el nino",
        "el pais",
        "el pa",
        "el espa",
        "le figaro",
        "le monde",
        "le labo",
        "la nacion",
        "der spiegel",
        "die welt",
        "die zeit",
        "ciudad ju",
        "ciudad juarez",
        "fort worth",
        "kansas city",
        "salt lake",
        "palm beach",
        "silicon valley",
        "buenos aires",
        "rio de janeiro",
        "hong kong",
        "tel aviv",
        "abu dhabi",
        "kuala lumpur",
        "costa rica",
        "puerto rico",
        "sri lanka",
        "saudi arabia",
        "united states",
        "united kingdom",
        "great britain",
        "estados unidos",
        "los estados unidos",
        "reino unido",
        "paises bajos",
        "arabia saudita",
        "nueva zelanda",
        "union europea",
        "etats unis",
        "royaume uni",
        "stany zjednoczone",
        "wielka brytania",
        "unia europejska",
        "rzeczpospolita polska",
        "white house",
        "wall street",
        "capitol hill",
        "downing street",
        "supreme court",
        "european union",
        "united nations",
        "red cross",
        "atlantic ocean",
        "pacific ocean",
        "indian ocean",
        "arctic ocean",
        "black sea",
        "red sea",
        "baltic sea",
        "north sea",
        "mediterranean sea",
        "persian gulf",
        "virgin atlantic",
        "norse atlantic",
        "tradepoint atlantic",
        "andreessen horowitz",
        "google deepmind",
        "nvidia blackwell",
        "rajya sabha",
        "lok sabha",
        "buckfast abbey",
        "parmigiano reggiano",
        "chrysler pacifica",
        "baker tilly",
        "sloan kettering",
        "bloomberg businessweek",
        "putin kremlin",
    }
)
_NON_PERSON_KEYWORDS: frozenset[str] = frozenset(
    {
        "ocean",
        "sea",
        "river",
        "lake",
        "bay",
        "gulf",
        "canal",
        "island",
        "islands",
        "mountain",
        "valley",
        "county",
        "city",
        "province",
        "voivodeship",
        "district",
        "ciudad",
        "estados",
        "unidos",
        "unido",
        "reino",
        "republica",
        "paises",
        "airport",
        "castle",
        "abbey",
        "palace",
        "cathedral",
        "monastery",
        "kremlin",
        "university",
        "college",
        "hospital",
        "ministry",
        "ministerio",
        "gobierno",
        "department",
        "commission",
        "council",
        "parliament",
        "parlamento",
        "congress",
        "congreso",
        "senate",
        "senado",
        "sejm",
        "sabha",
        "court",
        "police",
        "party",
        "union",
        "alliance",
        "association",
        "foundation",
        "institute",
        "corporation",
        "airlines",
        "airways",
        "ventures",
        "times",
        "herald",
        "tribune",
        "journal",
        "news",
        "press",
        "businessweek",
        "wikimedia",
        "commons",
        "deepmind",
        "atlantic",
        "pacific",
    }
)
_LEADING_NON_PERSON_ARTICLES: frozenset[str] = frozenset(
    {"a", "an", "the", "los", "las", "les", "der", "die", "das", "het", "gli"}
)


def is_junk_person_name(name: str, external_id: str | None = None) -> bool:
    """Return True if a person name is an obvious NER artifact (articles, digits, stutters, non-persons)."""
    if external_id and external_id.startswith("Q") and external_id[1:].isdigit():
        return False
    folded = name.translate(_LATIN_TRANSLIT)
    nfkd = unicodedata.normalize("NFKD", folded)
    ascii_str = "".join(ch for ch in nfkd if not unicodedata.combining(ch))
    raw_words = re.sub(r"[^a-z0-9]+", " ", ascii_str.lower()).split()
    if not raw_words or len(raw_words) < 2:
        return True
    if raw_words[0] in _LEADING_NON_PERSON_ARTICLES:
        return True
    if any(ch.isdigit() for ch in name):
        return True
    if len(set(raw_words)) < len(raw_words):
        return True
    norm = normalize_name(name, entity_type=EntityType.place.value)
    words = norm.split()
    return (
        norm in _NON_PERSON_EXACT
        or any(w in _NON_PERSON_KEYWORDS for w in words)
        or any(w in _NON_PERSON_KEYWORDS for w in raw_words)
    )


@dataclass(frozen=True)
class MergePreview:
    entity_type: str
    winner_id: str
    winner_name: str
    merged_names: list[str]
    similarity: float


@dataclass
class DedupStats:
    dry_run: bool
    entity_types_checked: list[str]
    candidates_evaluated: int = 0
    clusters_found: int = 0
    entities_merged: int = 0
    misclassified_repaired: int = 0
    connections_relinked: int = 0
    connections_deduped: int = 0
    sources_relinked: int = 0
    sources_deduped: int = 0
    duration_ms: float = 0.0
    sample_merges: list[dict[str, object]] = field(default_factory=list)


_ORG_ALIASES: dict[str, str] = {
    "eu": "european union",
    "un": "united nations",
    "nato": "north atlantic treaty organization",
    "us congress": "united states congress",
    "u s congress": "united states congress",
    "us senate": "united states senate",
    "u s senate": "united states senate",
    "gop": "republican party",
    "ec": "european commission",
    "ep": "european parliament",
    "who": "world health organization",
    "imf": "international monetary fund",
    "wto": "world trade organization",
    "osce": "organization for security and co operation in europe",
}
_ORG_SUFFIXES: frozenset[str] = frozenset(
    {"inc", "incorporated", "corp", "corporation", "ltd", "limited", "llc", "plc", "co"}
)
_PLACE_PREFIXES: tuple[str, ...] = (
    "city of ",
    "state of ",
    "republic of ",
    "kingdom of ",
    "province of ",
    "municipality of ",
    "greater ",
    "metropolitan ",
)


def normalize_name(name: str, *, entity_type: str = "") -> str:
    """Fold diacritics (including Polish ł/Ł, ß, ø, æ), punctuation, and titles/aliases."""
    translit = name.translate(_LATIN_TRANSLIT)
    nfkd = unicodedata.normalize("NFKD", translit)
    ascii_str = "".join(ch for ch in nfkd if not unicodedata.combining(ch))
    cleaned = _NON_ALNUM_RE.sub(" ", ascii_str.lower()).strip()
    if not cleaned:
        return ""
    if entity_type == EntityType.place.value:
        for prefix in _PLACE_PREFIXES:
            if cleaned.startswith(prefix) and len(cleaned) > len(prefix) + 2:
                cleaned = cleaned[len(prefix) :].strip()
                break
        return _PLACE_ALIASES.get(cleaned, cleaned)
    if entity_type == EntityType.organization.value:
        if cleaned.startswith("the ") and len(cleaned) > 6:
            cleaned = cleaned[4:].strip()
        tokens = [t for t in cleaned.split() if t]
        while len(tokens) > 1 and tokens[-1] in _ORG_SUFFIXES:
            tokens.pop()
        joined = " ".join(tokens)
        return _ORG_ALIASES.get(joined, joined)
    if entity_type == EntityType.person.value:
        tokens = [t for t in cleaned.split() if t]
        while len(tokens) > 2 and tokens[0] in _PERSON_TITLES:
            tokens.pop(0)
        return " ".join(tokens)
    return cleaned


def _char_trigrams(s: str) -> set[str]:
    padded = f"  {s}  "
    return {padded[i : i + 3] for i in range(len(padded) - 2)}


def _trigram_cosine(a: str, b: str) -> float:
    if not a or not b:
        return 0.0
    ta = _char_trigrams(a)
    tb = _char_trigrams(b)
    if not ta or not tb:
        return 0.0
    return len(ta & tb) / math.sqrt(len(ta) * len(tb))


def _name_similarity(norm_a: str, norm_b: str, *, entity_type: str) -> float:
    if not norm_a or not norm_b:
        return 0.0
    if norm_a == norm_b:
        return 1.0

    seq = SequenceMatcher(None, norm_a, norm_b).ratio()
    tri = _trigram_cosine(norm_a, norm_b)
    base = 0.5 * seq + 0.5 * tri

    # Person middle-name/initial boost: "donald trump" vs "donald j trump" / "donald john trump"
    if entity_type == EntityType.person.value:
        toks_a = norm_a.split()
        toks_b = norm_b.split()
        if (
            len(toks_a) >= 2
            and len(toks_b) >= 2
            and toks_a[0] == toks_b[0]
            and toks_a[-1] == toks_b[-1]
        ):
            shorter, longer = (
                (set(toks_a), set(toks_b))
                if len(toks_a) <= len(toks_b)
                else (set(toks_b), set(toks_a))
            )
            if shorter <= longer:
                base = max(base, 0.94)
        # Mild spelling variant of same first+last name (e.g. "volodymyr zelensky" vs "zelenskyy")
        elif (
            len(toks_a) >= 2
            and len(toks_b) >= 2
            and SequenceMatcher(None, toks_a[0], toks_b[0]).ratio() >= 0.85
            and SequenceMatcher(None, toks_a[-1], toks_b[-1]).ratio() >= 0.88
        ):
            base = max(base, 0.90)
        # GDELT accented-surname truncation (e.g. "bruno rodr" vs "bruno rodriguez")
        elif (
            len(toks_a) >= 2
            and len(toks_b) >= 2
            and toks_a[0] == toks_b[0]
            and min(len(toks_a[-1]), len(toks_b[-1])) >= 4
            and (toks_a[-1].startswith(toks_b[-1]) or toks_b[-1].startswith(toks_a[-1]))
        ):
            base = max(base, 0.91)

    return min(1.0, base)


def _text_tokens(text: str | None) -> set[str]:
    if not text:
        return set()
    norm = normalize_name(text)
    return {t for t in norm.split() if len(t) >= 3 and t not in _STOPWORDS}


def _set_overlap_score(a: set[str], b: set[str]) -> float:
    if not a or not b:
        return 0.0
    inter = len(a & b)
    if inter == 0:
        return 0.0
    return inter / math.sqrt(len(a) * len(b))


def _neighbor_overlap(a: set[uuid.UUID], b: set[uuid.UUID]) -> float:
    if not a or not b:
        return 0.0
    inter = len(a & b)
    if inter == 0:
        return 0.0
    return inter / math.sqrt(len(a) * len(b))


def _haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    r = 6371.0
    p1, p2 = math.radians(lat1), math.radians(lat2)
    dp = math.radians(lat2 - lat1)
    dl = math.radians(lon2 - lon1)
    a = math.sin(dp / 2.0) ** 2 + math.cos(p1) * math.cos(p2) * math.sin(dl / 2.0) ** 2
    return 2.0 * r * math.atan2(math.sqrt(a), math.sqrt(max(0.0, 1.0 - a)))


def _is_wikidata_qid(ext_id: str | None) -> bool:
    return bool(
        ext_id and len(ext_id) >= 2 and ext_id[0] == "Q" and ext_id[1:].isdigit()
    )


def evaluate_duplicate_similarity(
    a: Entity,
    b: Entity,
    *,
    norm_a: str,
    norm_b: str,
    neighbors_a: set[uuid.UUID],
    neighbors_b: set[uuid.UUID],
    desc_a: set[str],
    desc_b: set[str],
) -> float:
    """Compute context-aware duplicate probability in [0.0, 1.0] with strict safety vetoes."""
    etype = str(getattr(a.type, "value", a.type))
    name_sim = _name_similarity(norm_a, norm_b, entity_type=etype)
    graph_sim = _neighbor_overlap(neighbors_a, neighbors_b)
    desc_sim = _set_overlap_score(desc_a, desc_b)

    both_wd = _is_wikidata_qid(a.external_id) and _is_wikidata_qid(b.external_id)

    if etype == EntityType.person.value:
        if name_sim < 0.78:
            return 0.0
        # Hard veto: conflicting birth years (>2 years apart) -> different people (e.g. father/son)
        if a.occurred_at is not None and b.occurred_at is not None:
            if abs(a.occurred_at.year - b.occurred_at.year) > 2:
                return 0.0
            birth_match = 1.0
        else:
            birth_match = 0.0
        # Hard veto: two distinct canonical Wikidata QIDs require strong multi-signal proof
        if (
            both_wd
            and a.external_id != b.external_id
            and (name_sim < 0.96 or (birth_match < 1.0 and graph_sim < 0.35))
        ):
            return 0.0
        # Exact normalized name match between Wikidata & GDELT/manual (with no birth conflict)
        country_match = (
            1.0
            if a.country_code and b.country_code and a.country_code == b.country_code
            else 0.0
        )
        if name_sim >= 0.99 and not both_wd:
            return min(1.0, 0.90 + 0.05 * country_match + 0.05 * graph_sim)
        context = max(birth_match, country_match)
        score = 0.62 * name_sim + 0.20 * graph_sim + 0.10 * desc_sim + 0.08 * context
        if name_sim >= 0.90 and (graph_sim > 0 or country_match > 0 or birth_match > 0):
            score = max(score, 0.87)
        return min(1.0, score)

    if etype == EntityType.place.value:
        if name_sim < 0.75:
            return 0.0
        # Hard veto: different countries -> different cities (e.g., Warsaw PL vs Warsaw US)
        if a.country_code and b.country_code and a.country_code != b.country_code:
            return 0.0
        # Hard veto: different place_kind (e.g. New York city vs New York state/region)
        if a.place_kind and b.place_kind and a.place_kind != b.place_kind:
            return 0.0
        geo_sim = 0.0
        if (
            a.latitude is not None
            and a.longitude is not None
            and b.latitude is not None
            and b.longitude is not None
        ):
            dist_km = _haversine_km(a.latitude, a.longitude, b.latitude, b.longitude)
            if dist_km > 40.0:
                return 0.0
            geo_sim = 1.0 if dist_km <= 15.0 else 0.6
        elif a.country_code and b.country_code and a.country_code == b.country_code:
            geo_sim = 0.85
        if both_wd and a.external_id != b.external_id and name_sim < 0.96:
            return 0.0
        if name_sim >= 0.99 and not both_wd and geo_sim >= 0.6:
            return 0.95
        return min(
            1.0, 0.58 * name_sim + 0.24 * geo_sim + 0.10 * graph_sim + 0.08 * desc_sim
        )

    if etype == EntityType.event.value:
        # Hard veto: events > 7 days apart are distinct occurrences (e.g. annual summits)
        if (
            a.occurred_at is not None
            and b.occurred_at is not None
            and abs((a.occurred_at - b.occurred_at).days) > 7
        ):
            return 0.0
        if (
            a.country_code
            and b.country_code
            and a.country_code != b.country_code
            and name_sim < 0.92
        ):
            return 0.0
        if name_sim < 0.55:
            return 0.0
        if name_sim < 0.78 and graph_sim < 0.35:
            return 0.0
        if both_wd and a.external_id != b.external_id and name_sim < 0.95:
            return 0.0
        geo_sim = (
            1.0
            if a.country_code and b.country_code and a.country_code == b.country_code
            else 0.0
        )
        if name_sim >= 0.96 and not both_wd:
            return 0.94
        if (
            graph_sim >= 0.50
            and name_sim >= 0.68
            and (geo_sim >= 1.0 or (not a.country_code and not b.country_code))
            and (
                a.occurred_at is None
                or b.occurred_at is None
                or abs((a.occurred_at - b.occurred_at).days) <= 3
            )
        ):
            boosted = (
                0.42 * name_sim
                + 0.40 * graph_sim
                + 0.10 * desc_sim
                + 0.08 * max(geo_sim, 0.5)
            )
            if graph_sim >= 0.60 and name_sim >= 0.70:
                boosted = max(boosted, 0.86)
            return min(1.0, boosted)
        return min(
            1.0, 0.50 * name_sim + 0.30 * graph_sim + 0.12 * desc_sim + 0.08 * geo_sim
        )

    if etype == EntityType.publication.value:
        if (
            a.url
            and b.url
            and canonicalize_publication_url(a.url)
            == canonicalize_publication_url(b.url)
        ):
            return 1.0
        same_pub = bool(
            a.publisher
            and b.publisher
            and a.publisher.strip().lower() == b.publisher.strip().lower()
        )
        pub_dt_a = a.published_at or a.occurred_at
        pub_dt_b = b.published_at or b.occurred_at
        within_window = (
            pub_dt_a is None or pub_dt_b is None or abs((pub_dt_a - pub_dt_b).days) <= 2
        )
        if same_pub and within_window and name_sim >= 0.90:
            return 0.94
        return 0.0

    # Organization
    if name_sim < 0.80:
        return 0.0
    if both_wd and a.external_id != b.external_id and name_sim < 0.96:
        return 0.0
    geo_sim = (
        1.0
        if a.country_code and b.country_code and a.country_code == b.country_code
        else 0.0
    )
    if name_sim >= 0.99 and not both_wd:
        return 0.95
    score = 0.65 * name_sim + 0.20 * graph_sim + 0.10 * desc_sim + 0.05 * geo_sim
    if name_sim >= 0.88 and (graph_sim > 0 or geo_sim > 0):
        score = max(score, 0.88)
    return min(1.0, score)


def _blocking_keys(ent: Entity, norm: str) -> list[str]:
    etype = str(getattr(ent.type, "value", ent.type))
    if not norm:
        return []
    keys = [f"exact:{norm}"]
    tokens = norm.split()

    if etype == EntityType.person.value and len(tokens) >= 2:
        keys.append(f"last_fi:{tokens[-1][:4]}:{tokens[0][:3]}")
    elif etype == EntityType.place.value:
        cc = (ent.country_code or "").upper()
        keys.append(f"place_cc:{cc}:{norm[:5]}")
        if tokens:
            keys.append(f"place_tok:{cc}:{tokens[0][:5]}")
        if ent.latitude is not None and ent.longitude is not None:
            keys.append(f"grid_r:{round(ent.latitude, 1)}:{round(ent.longitude, 1)}")
            keys.append(
                f"grid_f:{math.floor(ent.latitude * 10)}:{math.floor(ent.longitude * 10)}"
            )
    elif etype == EntityType.event.value:
        cc = (ent.country_code or "").upper()
        meaningful = [t for t in tokens if len(t) >= 4 and t not in _STOPWORDS]
        if ent.occurred_at is not None:
            # 3-day sliding window catches midnight UTC straddles & next-day follow-ups
            for delta in (-1, 0, 1):
                day_str = (ent.occurred_at + timedelta(days=delta)).strftime("%Y-%m-%d")
                keys.append(f"ev_day:{day_str}:{cc}")
            if meaningful:
                ranked = sorted(meaningful, key=len, reverse=True)
                keys.append(f"ev_yr:{ent.occurred_at.year}:{ranked[0][:8]}")
                if len(ranked) >= 2:
                    t1, t2 = sorted((ranked[0][:6], ranked[1][:6]))
                    keys.append(f"ev_pair:{ent.occurred_at.year}:{t1}:{t2}")
        elif meaningful:
            anchor = max(meaningful, key=len)[:8]
            keys.append(f"ev_nodate:{cc}:{anchor}")
    elif etype == EntityType.publication.value:
        if ent.url:
            keys.append(f"pub_url:{canonicalize_publication_url(ent.url)}")
        if ent.publisher:
            pub_key = ent.publisher.strip().lower()
            pub_dt = ent.published_at or ent.occurred_at
            if pub_dt is not None:
                for delta in (-1, 0, 1):
                    day_str = (pub_dt + timedelta(days=delta)).strftime("%Y-%m-%d")
                    keys.append(f"pub_out:{pub_key}:{day_str}")
            else:
                keys.append(f"pub_out:{pub_key}:{norm[:16]}")
    elif etype == EntityType.organization.value and tokens:
        meaningful = [t for t in tokens if len(t) >= 3 and t not in _STOPWORDS]
        cc = (ent.country_code or "").upper()
        if meaningful:
            keys.append(f"org:{meaningful[0][:6]}:{cc}")
        if len(tokens) >= 2:
            keys.append(f"org_fl:{tokens[0][:4]}:{tokens[-1][:4]}")
        if len(meaningful) >= 2:
            acr = "".join(t[0] for t in meaningful)
            if 2 <= len(acr) <= 8:
                keys.append(f"org_acr:{acr}")
        elif len(tokens) == 1 and 2 <= len(norm) <= 8:
            keys.append(f"org_acr:{norm}")
    return keys


def _winner_rank(ent: Entity) -> tuple[int, int, int, int, int]:
    """Higher tuple wins as canonical entity during merge."""
    richness = sum(
        1
        for v in (
            ent.description,
            ent.country_code,
            ent.city,
            ent.latitude,
            ent.occurred_at,
            ent.ended_at,
        )
        if v is not None
    )
    return (
        1 if ent.origin == "manual" else 0,
        1 if _is_wikidata_qid(ent.external_id) else 0,
        richness,
        ent.connection_count,
        len(ent.description or ""),
    )


class _UnionFind:
    def __init__(self, items: list[uuid.UUID]) -> None:
        self._parent = {x: x for x in items}

    def find(self, x: uuid.UUID) -> uuid.UUID:
        while self._parent[x] != x:
            self._parent[x] = self._parent[self._parent[x]]
            x = self._parent[x]
        return x

    def union(self, a: uuid.UUID, b: uuid.UUID) -> None:
        ra, rb = self.find(a), self.find(b)
        if ra != rb:
            self._parent[rb] = ra


async def _merge_cluster(
    session: AsyncSession,
    winner: Entity,
    losers: list[Entity],
    stats: DedupStats,
) -> None:
    """Safely merge loser entities into winner, relinking all connections & provenance."""
    loser_ids = [loser.id for loser in losers]
    if not loser_ids:
        return

    # 1. Enrich missing fields on winner from duplicates (COALESCE semantics)
    for loser in losers:
        if not winner.description and loser.description:
            winner.description = loser.description
        if not winner.url and loser.url:
            winner.url = loser.url
        if not winner.publisher and loser.publisher:
            winner.publisher = loser.publisher
        if not winner.country_code and loser.country_code:
            winner.country_code = loser.country_code
            winner.country_name = loser.country_name
        if not winner.region and loser.region:
            winner.region = loser.region
        if not winner.city and loser.city:
            winner.city = loser.city
        if winner.latitude is None and loser.latitude is not None:
            winner.latitude = loser.latitude
            winner.longitude = loser.longitude
        if not winner.place_kind and loser.place_kind:
            winner.place_kind = loser.place_kind
        if winner.occurred_at is None and loser.occurred_at is not None:
            winner.occurred_at = loser.occurred_at
        if winner.ended_at is None and loser.ended_at is not None:
            winner.ended_at = loser.ended_at
        if winner.published_at is None and loser.published_at is not None:
            winner.published_at = loser.published_at
        if loser.source_updated_at is not None and (
            winner.source_updated_at is None
            or loser.source_updated_at > winner.source_updated_at
        ):
            winner.source_updated_at = loser.source_updated_at
        if not winner.external_id and loser.external_id:
            winner.external_id = loser.external_id
        if loser.is_fictional and not winner.is_fictional:
            winner.is_fictional = True
    session.add(winner)

    # 2. Relink connections and eliminate self-loops or identical duplicate edges
    existing_winner_conns = (
        await session.exec(
            select(Connection).where(
                or_(
                    col(Connection.source_id) == winner.id,
                    col(Connection.target_id) == winner.id,
                )
            )
        )
    ).all()
    seen_edges: set[tuple[uuid.UUID, uuid.UUID, str]] = {
        (c.source_id, c.target_id, str(getattr(c.label, "value", c.label)))
        for c in existing_winner_conns
    }

    loser_conns = (
        await session.exec(
            select(Connection).where(
                or_(
                    col(Connection.source_id).in_(loser_ids),
                    col(Connection.target_id).in_(loser_ids),
                )
            )
        )
    ).all()
    loser_id_set = set(loser_ids)
    for conn in loser_conns:
        new_src = winner.id if conn.source_id in loser_id_set else conn.source_id
        new_dst = winner.id if conn.target_id in loser_id_set else conn.target_id
        lbl = str(getattr(conn.label, "value", conn.label))
        edge_key = (new_src, new_dst, lbl)
        if new_src == new_dst or edge_key in seen_edges:
            await session.delete(conn)
            stats.connections_deduped += 1
        else:
            seen_edges.add(edge_key)
            conn.source_id = new_src
            conn.target_id = new_dst
            conn.weight_updated_at = None
            session.add(conn)
            stats.connections_relinked += 1

    # 3. Relink provenance source_references without duplicating URLs
    winner_sources = (
        await session.exec(
            select(SourceReference).where(col(SourceReference.target_id) == winner.id)
        )
    ).all()
    seen_urls: set[tuple[str, str]] = {(s.source_name, s.url) for s in winner_sources}

    loser_sources = (
        await session.exec(
            select(SourceReference).where(col(SourceReference.target_id).in_(loser_ids))
        )
    ).all()
    for src in loser_sources:
        skey = (src.source_name, src.url)
        if skey in seen_urls:
            await session.delete(src)
            stats.sources_deduped += 1
        else:
            seen_urls.add(skey)
            src.target_id = winner.id
            session.add(src)
            stats.sources_relinked += 1

    # 4. Record permanent EntityAlias redirects (updating transitive aliases) & delete losers
    winner_type = str(getattr(winner.type, "value", winner.type))
    for loser_id in loser_ids:
        prior_aliases = (
            await session.exec(
                select(EntityAlias).where(col(EntityAlias.canonical_id) == loser_id)
            )
        ).all()
        for prior in prior_aliases:
            prior.canonical_id = winner.id
            session.add(prior)

        existing_alias = await session.get(EntityAlias, loser_id)
        if existing_alias is not None:
            existing_alias.canonical_id = winner.id
            session.add(existing_alias)
        else:
            session.add(
                EntityAlias(
                    alias_id=loser_id,
                    canonical_id=winner.id,
                    entity_type=winner_type,
                    reason="dedup_merge",
                )
            )

    await session.exec(delete(Entity).where(col(Entity.id).in_(loser_ids)))
    stats.entities_merged += len(loser_ids)


async def _repair_misclassified_gdelt_persons(
    session: AsyncSession,
    *,
    dry_run: bool,
    stats: DedupStats,
) -> list[uuid.UUID]:
    """Repair GDELT NER false positives where a place/org (e.g. 'Los Angeles') was tagged as person.

    If a canonical Place already exists with the same normalized name, converts any
    `misclassified_person ATTENDED event` links into `event LOCATED_IN canonical_place`,
    and removes the bogus person row. Otherwise removes clearly non-person NER artifacts.
    """
    gdelt_persons = list(
        (
            await session.exec(
                select(Entity).where(
                    (col(Entity.type) == EntityType.person)
                    & col(Entity.external_id).startswith("gdelt_person:")
                )
            )
        ).all()
    )
    if not gdelt_persons:
        return []

    places = list(
        (
            await session.exec(
                select(Entity).where(col(Entity.type) == EntityType.place)
            )
        ).all()
    )
    orgs = list(
        (
            await session.exec(
                select(Entity).where(col(Entity.type) == EntityType.organization)
            )
        ).all()
    )
    place_by_norm: dict[str, Entity] = {}
    for pl in places:
        n = normalize_name(pl.name, entity_type=EntityType.place.value)
        if n and (
            n not in place_by_norm or _winner_rank(pl) > _winner_rank(place_by_norm[n])
        ):
            place_by_norm[n] = pl

    org_norms: set[str] = {
        normalize_name(o.name, entity_type=EntityType.organization.value) for o in orgs
    }

    repaired_targets: list[uuid.UUID] = []
    for p in gdelt_persons:
        norm = normalize_name(p.name, entity_type=EntityType.place.value)
        is_known_place = norm in place_by_norm
        is_known_org = norm in org_norms
        is_non_person_pattern = is_junk_person_name(p.name, p.external_id)
        is_non_human_bio = is_non_human_description(p.description)
        if not (
            is_known_place or is_known_org or is_non_person_pattern or is_non_human_bio
        ):
            continue

        canonical_place = place_by_norm.get(norm)
        stats.misclassified_repaired += 1
        if len(stats.sample_merges) < 25:
            stats.sample_merges.append(
                {
                    "entity_type": "misclassified_person",
                    "winner_id": str(canonical_place.id) if canonical_place else "",
                    "winner_name": (
                        f"{canonical_place.name} (place)"
                        if canonical_place
                        else "removed (non-person NER)"
                    ),
                    "merged_names": [p.name],
                    "similarity": 1.0,
                }
            )
        if dry_run:
            continue

        p_conns = list(
            (
                await session.exec(
                    select(Connection).where(
                        or_(
                            col(Connection.source_id) == p.id,
                            col(Connection.target_id) == p.id,
                        )
                    )
                )
            ).all()
        )
        if canonical_place is not None:
            existing_place_edges = (
                await session.exec(
                    select(Connection).where(
                        col(Connection.target_id) == canonical_place.id
                    )
                )
            ).all()
            seen_loc_sources = {c.source_id for c in existing_place_edges}
            for c in p_conns:
                other_id = c.target_id if c.source_id == p.id else c.source_id
                lbl = str(getattr(c.label, "value", c.label))
                if (
                    lbl == "ATTENDED"
                    and other_id != canonical_place.id
                    and other_id not in seen_loc_sources
                ):
                    seen_loc_sources.add(other_id)
                    c.source_id = other_id
                    c.target_id = canonical_place.id
                    c.source_type = EntityType.event.value
                    c.target_type = EntityType.place.value
                    c.label = "LOCATED_IN"  # type: ignore[assignment]
                    c.description = "Event location"
                    c.weight_updated_at = None
                    session.add(c)
                    stats.connections_relinked += 1
                else:
                    await session.delete(c)
                    stats.connections_deduped += 1
            repaired_targets.append(canonical_place.id)
            existing_alias = await session.get(EntityAlias, p.id)
            if existing_alias is None:
                session.add(
                    EntityAlias(
                        alias_id=p.id,
                        canonical_id=canonical_place.id,
                        entity_type=EntityType.place.value,
                        reason="misclassified_person",
                    )
                )
        else:
            for c in p_conns:
                await session.delete(c)
                stats.connections_deduped += 1

        await session.exec(
            delete(SourceReference).where(col(SourceReference.target_id) == p.id)
        )
        await session.delete(p)

    return repaired_targets


async def run_deduplication_pipeline(
    session: AsyncSession,
    *,
    entity_types: list[EntityType] | None = None,
    min_similarity: float = 0.84,
    dry_run: bool = False,
    max_block_size: int = 80,
    max_merges: int = 500,
) -> DedupStats:
    """Detect and safely merge duplicate entities using blocking + context similarity."""
    t0 = time.perf_counter()
    target_types = entity_types or [
        EntityType.person,
        EntityType.place,
        EntityType.event,
        EntityType.organization,
        EntityType.publication,
    ]
    stats = DedupStats(
        dry_run=dry_run,
        entity_types_checked=[et.value for et in target_types],
    )

    merged_winner_ids: list[uuid.UUID] = []

    # Phase 0: Repair GDELT NER misclassifications (e.g., 'Los Angeles' tagged as person)
    if EntityType.person in target_types:
        repaired_ids = await _repair_misclassified_gdelt_persons(
            session, dry_run=dry_run, stats=stats
        )
        merged_winner_ids.extend(repaired_ids)
        if not dry_run and repaired_ids:
            await session.flush()

    # Preload lightweight adjacency map (entity_id -> set of neighbor entity_ids) once
    all_edge_pairs = (
        await session.exec(select(col(Connection.source_id), col(Connection.target_id)))
    ).all()
    neighbors: dict[uuid.UUID, set[uuid.UUID]] = defaultdict(set)
    for src_id, dst_id in all_edge_pairs:
        neighbors[src_id].add(dst_id)
        neighbors[dst_id].add(src_id)

    for etype in target_types:
        entities = list(
            (await session.exec(select(Entity).where(col(Entity.type) == etype))).all()
        )
        if len(entities) < 2:
            continue

        by_id = {e.id: e for e in entities}
        norm_map = {
            e.id: normalize_name(e.name, entity_type=etype.value) for e in entities
        }
        desc_map = {e.id: _text_tokens(e.description) for e in entities}

        # Build smart candidate blocks
        blocks: dict[str, list[uuid.UUID]] = defaultdict(list)
        for ent in entities:
            for key in _blocking_keys(ent, norm_map[ent.id]):
                blocks[key].append(ent.id)

        uf = _UnionFind([e.id for e in entities])
        evaluated_pairs: set[tuple[uuid.UUID, uuid.UUID]] = set()
        pair_scores: dict[tuple[uuid.UUID, uuid.UUID], float] = {}

        for members in blocks.values():
            if len(members) < 2 or len(members) > max_block_size:
                continue
            for i in range(len(members)):
                id_a = members[i]
                for j in range(i + 1, len(members)):
                    id_b = members[j]
                    if id_a == id_b:
                        continue
                    pair = (id_a, id_b) if id_a < id_b else (id_b, id_a)
                    if pair in evaluated_pairs:
                        continue
                    evaluated_pairs.add(pair)
                    stats.candidates_evaluated += 1

                    sim = evaluate_duplicate_similarity(
                        by_id[id_a],
                        by_id[id_b],
                        norm_a=norm_map[id_a],
                        norm_b=norm_map[id_b],
                        neighbors_a=neighbors.get(id_a, set()),
                        neighbors_b=neighbors.get(id_b, set()),
                        desc_a=desc_map[id_a],
                        desc_b=desc_map[id_b],
                    )
                    if sim >= min_similarity:
                        uf.union(id_a, id_b)
                        pair_scores[pair] = sim

        # Collect multi-member clusters
        clusters: dict[uuid.UUID, list[Entity]] = defaultdict(list)
        for ent in entities:
            clusters[uf.find(ent.id)].append(ent)

        for cluster in clusters.values():
            if len(cluster) < 2:
                continue
            if stats.entities_merged >= max_merges:
                break

            cluster.sort(key=_winner_rank, reverse=True)
            winner = cluster[0]
            losers = cluster[1:]
            stats.clusters_found += 1

            cluster_sims = [
                pair_scores.get(
                    (winner.id, lo.id) if winner.id < lo.id else (lo.id, winner.id),
                    min_similarity,
                )
                for lo in losers
            ]
            avg_sim = round(sum(cluster_sims) / max(1, len(cluster_sims)), 4)

            if len(stats.sample_merges) < 25:
                stats.sample_merges.append(
                    {
                        "entity_type": etype.value,
                        "winner_id": str(winner.id),
                        "winner_name": winner.name,
                        "merged_names": [lo.name for lo in losers],
                        "similarity": avg_sim,
                    }
                )

            if dry_run:
                stats.entities_merged += len(losers)
            else:
                await _merge_cluster(session, winner, losers, stats)
                merged_winner_ids.append(winner.id)
                if len(merged_winner_ids) % 50 == 0:
                    await session.commit()

    if not dry_run:
        await session.commit()
        if merged_winner_ids:
            await run_link_weight_pipeline(
                session, entity_ids=merged_winner_ids, commit=True
            )

    stats.duration_ms = round((time.perf_counter() - t0) * 1000.0, 2)
    return stats
