"""GDELT 2.0 15-minute global news Events + Global Knowledge Graph (GKG) adapter.

Supports any `ResolvedFilter` (WORLD, EU, NATO, US, EUROPE, explicit countries,
regions, or cities), parses compressed CSVs in-memory with Polars, resolves named
people/organizations/places against existing catalog entities to avoid duplicates,
and produces Caatch Parquet-ready entities, connections, and news provenance links.
"""

import asyncio
import io
import re
import unicodedata
import zipfile
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Self
from urllib.parse import urlparse

import httpx
import polars as pl

from caatch_pipelines.config import FetchConfig, GdeltSourceConfig
from caatch_pipelines.filters import ResolvedFilter
from caatch_pipelines.geo import COUNTRIES, resolve_country_by_fips
from caatch_pipelines.ids import connection_uuid, content_hash, entity_uuid, source_uuid
from caatch_pipelines.publications import PublicationEngine
from caatch_pipelines.retry import RetryPolicy, retry_async
from caatch_pipelines.schemas import (
    CATALOG_SCHEMA,
    CONNECTION_SCHEMA,
    ENTITY_SCHEMA,
    SOURCE_SCHEMA,
    empty_frame,
)
from caatch_pipelines.sources.wikipedia import WikipediaClient
from caatch_pipelines.text_utils import clean_display_text
from caatch_pipelines.transform import TransformedDataset

GDELT_LASTUPDATE_URL = "http://data.gdeltproject.org/gdeltv2/lastupdate.txt"
GDELT_BASE_URL = "http://data.gdeltproject.org/gdeltv2"

_EUROPE_FIPS: list[str] = [c.fips for c in COUNTRIES if c.continent == "EUROPE"]
_EUROPE_ISO3: list[str] = [c.iso3 for c in COUNTRIES if c.continent == "EUROPE"]

_TIMESTAMP_RE = re.compile(r"(\d{14})\.export\.CSV\.zip")
_PAGE_TITLE_RE = re.compile(
    r"<PAGE_TITLE>(.*?)</PAGE_TITLE>", re.IGNORECASE | re.DOTALL
)
_WHITESPACE_RE = re.compile(r"\s+")
_BAD_NAME_TOKENS = {
    "reuters",
    "associated press",
    "bloomberg",
    "bloomberg businessweek",
    "getty images",
    "shutterstock",
    "ap photo",
    "afp",
    "cnn",
    "bbc",
    "fox news",
    "new york times",
    "washington post",
    "the guardian",
    "wall street journal",
    "los angeles times",
    "white house",
    "wall street",
    "capitol hill",
    "downing street",
    "supreme court",
    "european union",
    "european commission",
    "european parliament",
    "united nations",
    "red cross",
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
    "santa barbara",
    "new york",
    "new jersey",
    "new mexico",
    "new orleans",
    "new hampshire",
    "new england",
    "north carolina",
    "south carolina",
    "north dakota",
    "south dakota",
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
    "mar a lago",
    "silicon valley",
    "buenos aires",
    "rio de janeiro",
    "sao paulo",
    "hong kong",
    "tel aviv",
    "abu dhabi",
    "kuala lumpur",
    "st petersburg",
    "saint petersburg",
    "costa rica",
    "puerto rico",
    "sri lanka",
    "saudi arabia",
    "united states",
    "united kingdom",
    "great britain",
    "northern ireland",
    "estados unidos",
    "los estados unidos",
    "reino unido",
    "paises bajos",
    "arabia saudita",
    "nueva zelanda",
    "corea del norte",
    "corea del sur",
    "union europea",
    "etats unis",
    "royaume uni",
    "pays bas",
    "union europeenne",
    "vereinigte staaten",
    "vereinigtes konigreich",
    "europaische union",
    "stany zjednoczone",
    "wielka brytania",
    "unia europejska",
    "rzeczpospolita polska",
    "nowa zelandia",
    "arabia saudyjska",
    "korea poludniowa",
    "korea polnocna",
    "federacja rosyjska",
    "stati uniti",
    "regno unito",
    "paesi bassi",
    "unione europea",
    "middle east",
    "eastern europe",
    "western europe",
    "north america",
    "south america",
    "latin america",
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
    "putin kremlin",
}

_NON_PERSON_KEYWORDS = frozenset(
    {
        "ocean",
        "sea",
        "river",
        "lake",
        "bay",
        "gulf",
        "strait",
        "canal",
        "island",
        "islands",
        "mountain",
        "mountains",
        "valley",
        "desert",
        "peninsula",
        "county",
        "city",
        "town",
        "village",
        "state",
        "province",
        "voivodeship",
        "district",
        "municipality",
        "ciudad",
        "estados",
        "unidos",
        "unido",
        "reino",
        "republica",
        "paises",
        "airport",
        "highway",
        "bridge",
        "street",
        "avenue",
        "boulevard",
        "plaza",
        "square",
        "park",
        "castle",
        "abbey",
        "palace",
        "cathedral",
        "monastery",
        "kremlin",
        "university",
        "college",
        "school",
        "hospital",
        "ministry",
        "ministerio",
        "gobierno",
        "department",
        "agency",
        "bureau",
        "committee",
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
        "military",
        "army",
        "navy",
        "airforce",
        "airlines",
        "airways",
        "party",
        "union",
        "alliance",
        "federation",
        "association",
        "foundation",
        "institute",
        "corporation",
        "company",
        "ventures",
        "capital",
        "bank",
        "group",
        "media",
        "news",
        "press",
        "times",
        "herald",
        "tribune",
        "gazette",
        "journal",
        "post",
        "telegraph",
        "daily",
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

_NON_HUMAN_EXTRACT_RE = re.compile(
    r"\b(?:is|was|are|were)\s+(?:a|an|the)\s+(?:[a-z0-9,\-\s]{0,45}?\s+)?"
    r"(?:country|sovereign state|federal republic|republic|nation|city|capital city|"
    r"town|village|municipality|commune|county|state|province|region|island|"
    r"archipelago|river|lake|sea|ocean|canal|mountain|castle|abbey|monastery|"
    r"building|stadium|airport|climate phenomenon|weather phenomenon|"
    r"company|corporation|venture capital firm|investment firm|accounting network|"
    r"research laboratory|research institution|cancer treatment|organization|"
    r"organisation|political party|upper house|lower house|legislature|parliament|"
    r"newspaper|magazine|television series|television network|television channel|"
    r"news agency|media franchise|airline|microarchitecture|nameplate|vehicle|"
    r"automobile|cheese|food|dish|drink|brand|product|software|video game|"
    r"sports team|football club|military|treaty)"
    r"(?:\s+(?:in|of|that|which|located|situated|based|headquartered|with|for|from|"
    r"on|at|to|by|owned|developed|produced|created|published|founded|established|"
    r"consisting|comprising|bordering|primarily|mainly|originally|formerly|used|"
    r"appearing|composed|representing)|[,.;:\(\u2014\u2013\-]|$)",
    re.IGNORECASE,
)
_HUMAN_BIO_MARKER_RE = re.compile(
    r"\b(?:born\b|died\b|\d{4}\s*[\u2013\u2014\-]\s*\d{4}|"
    r"(?:is|was)\s+(?:a|an)\s+[a-z\-\s]{0,40}"
    r"(?:politician|diplomat|lawyer|attorney|judge|jurist|prosecutor|"
    r"businessman|businesswoman|executive|entrepreneur|journalist|reporter|"
    r"author|writer|novelist|poet|screenwriter|filmmaker|director|producer|"
    r"actor|actress|singer|songwriter|musician|composer|comedian|host|presenter|"
    r"designer|athlete|footballer|player|coach|scientist|professor|scholar|"
    r"historian|economist|philosopher|physician|surgeon|doctor|engineer|"
    r"architect|painter|sculptor|chef|model|general|admiral|officer|soldier|"
    r"pilot|astronaut|activist|philanthropist|cleric|priest|bishop|archbishop|"
    r"cardinal|pope|monarch|king|queen|prince|princess|emperor|president|"
    r"prime minister|minister|senator|governor|mayor|legislator|representative))\b",
    re.IGNORECASE,
)


def is_non_human_wikipedia_extract(extract: str | None) -> bool:
    """Return True if a Wikipedia lead extract clearly describes a non-human entity."""
    if not extract:
        return False
    head = extract[:420]
    if _HUMAN_BIO_MARKER_RE.search(head):
        return False
    return bool(_NON_HUMAN_EXTRACT_RE.search(head))


_COUNTRY_NAMES_NORM: frozenset[str] = frozenset(
    re.sub(r"[^a-z0-9]+", " ", c.name.lower()).strip() for c in COUNTRIES
)

CAMEO_ROOT_LABELS: dict[str, str] = {
    "01": "Public statement",
    "02": "Diplomatic appeal",
    "03": "Cooperation intent",
    "04": "Diplomatic consultation",
    "05": "Diplomatic cooperation",
    "06": "Material cooperation",
    "07": "Aid & support",
    "08": "Policy concession",
    "09": "Investigation",
    "10": "Formal demand",
    "11": "Political disapproval",
    "12": "Policy rejection",
    "13": "Strategic warning",
    "14": "Public protest",
    "15": "Military posture",
    "16": "Sanctions & reduced relations",
    "17": "Coercive action",
    "18": "Security incident",
    "19": "Military clash",
    "20": "Major security event",
}


@dataclass(frozen=True)
class GdeltFetchResult:
    dataset: TransformedDataset
    slices_fetched: int
    latest_slice_ts: str | None
    matched_events: int


def normalize_entity_name(name: str) -> str:
    """Fold diacritics (including Polish ł/Ł, ß, ø, æ), punctuation, and whitespace."""
    translit = name.translate(_LATIN_TRANSLIT)
    nfkd = unicodedata.normalize("NFKD", translit)
    ascii_str = "".join(ch for ch in nfkd if not unicodedata.combining(ch))
    cleaned = re.sub(r"[^a-z0-9]+", " ", ascii_str.lower()).strip()
    return cleaned


def _clean_text(text: str | None, max_len: int = 220) -> str:
    return clean_display_text(text, max_len=max_len)


def _parse_gdelt_geo(
    full_name: str | None, fips_code: str | None
) -> tuple[str | None, str | None, str | None, str | None]:
    """Parse GDELT ActionGeo_FullName into (country_code, country_name, region, city)."""
    c_info = resolve_country_by_fips(fips_code)
    country_code = c_info.iso2 if c_info else None
    country_name = c_info.name if c_info else None

    if not full_name:
        return country_code, country_name, None, None

    parts = [p.strip() for p in full_name.split(",") if p.strip()]
    if not parts:
        return country_code, country_name, None, None

    if len(parts) == 1:
        # Usually just the country name
        if not country_name:
            country_name = parts[0]
        return country_code, country_name, None, None
    if len(parts) == 2:
        # Region/State, Country (or City, Country)
        return country_code, country_name or parts[1], parts[0], None

    # 3+ parts: City, Region, Country
    city = parts[0]
    region = parts[1]
    return country_code, country_name or parts[-1], region, city


def _extract_page_title(extras_xml: str | None) -> str | None:
    if not extras_xml:
        return None
    m = _PAGE_TITLE_RE.search(extras_xml)
    if not m:
        return None
    title = _clean_text(m.group(1), max_len=200)
    return title if len(title) >= 12 else None


def _extract_gkg_location_names(raw_locations: str | None) -> set[str]:
    """Extract normalized place names from GDELT GKG V2Locations to filter NER false positives."""
    if not raw_locations:
        return set()
    names: set[str] = set()
    for entry in raw_locations.split(";"):
        fields = entry.split("#")
        if len(fields) < 2:
            continue
        fullname = fields[1].strip()
        if not fullname:
            continue
        for part in fullname.split(","):
            norm = normalize_entity_name(part)
            if norm:
                names.add(norm)
        full_norm = normalize_entity_name(fullname)
        if full_norm:
            names.add(full_norm)
    return names


def _parse_v2_names(
    raw: str | None,
    *,
    max_items: int,
    is_person: bool,
    excluded_norms: set[str] | None = None,
) -> list[str]:
    """Extract deduplicated clean names from GDELT GKG V2Persons or V2Organizations."""
    if not raw or max_items <= 0:
        return []
    blocked = excluded_norms or set()
    out: list[str] = []
    seen: set[str] = set()
    for token in raw.split(";"):
        name_part = token.split(",", 1)[0].strip()
        if not name_part or len(name_part) < 4 or len(name_part) > 70:
            continue
        if any(ch.isdigit() for ch in name_part):
            continue
        words = name_part.split()
        if is_person and (len(words) < 2 or len(words) > 4):
            continue
        norm = normalize_entity_name(name_part)
        if not norm or norm in seen or norm in _BAD_NAME_TOKENS or norm in blocked:
            continue
        if is_person:
            norm_words = norm.split()
            # Reject leading English/foreign articles ("A Christmas Carol", "Los Estados Unidos"),
            # digits, country names, repeated words, and non-person keywords.
            if (
                len(norm_words) < 2
                or norm_words[0] in _LEADING_NON_PERSON_ARTICLES
                or any(ch.isdigit() for ch in norm)
                or len(set(norm_words)) < len(norm_words)
                or norm in _COUNTRY_NAMES_NORM
                or any(w in _NON_PERSON_KEYWORDS for w in norm_words)
            ):
                continue
        seen.add(norm)
        # Preserve original capitalization if mixed, otherwise Title Case
        display = (
            name_part if any(c.isupper() for c in name_part) else name_part.title()
        )
        out.append(display)
        if len(out) >= max_items:
            break
    return out


def _domain_label(url: str) -> str:
    try:
        host = urlparse(url).netloc.lower()
        return host.removeprefix("www.") or "news"
    except ValueError:
        return "news"


def _parse_gdelt_datetime(
    dateadded: str | None, sqldate: str | None
) -> datetime | None:
    for raw, fmt in ((dateadded, "%Y%m%d%H%M%S"), (sqldate, "%Y%m%d")):
        if raw and len(raw.strip()) >= len(fmt.replace("%", "")):
            try:
                return datetime.strptime(raw.strip()[:14], fmt)
            except ValueError:
                continue
    return None


def _read_zip_tsv_bytes(raw_zip: bytes) -> bytes | None:
    try:
        with zipfile.ZipFile(io.BytesIO(raw_zip)) as zf:
            names = zf.namelist()
            if not names:
                return None
            return zf.read(names[0])
    except zipfile.BadZipFile:
        return None


def parse_gdelt_export_csv(raw_zip: bytes) -> pl.DataFrame:
    """Parse a GDELT 2.0 `.export.CSV.zip` slice into a typed Polars DataFrame."""
    tsv_bytes = _read_zip_tsv_bytes(raw_zip)
    if not tsv_bytes:
        return pl.DataFrame()

    # Select only needed columns by 0-based index for minimal memory footprint
    cols = [0, 1, 6, 7, 16, 17, 28, 31, 52, 53, 56, 57, 59, 60]
    names = [
        "event_id",
        "sqldate",
        "actor1_name",
        "actor1_country",
        "actor2_name",
        "actor2_country",
        "event_root_code",
        "num_mentions",
        "geo_fullname",
        "geo_fips",
        "geo_lat",
        "geo_lon",
        "dateadded",
        "source_url",
    ]
    try:
        df = pl.read_csv(
            io.BytesIO(tsv_bytes),
            separator="\t",
            has_header=False,
            columns=cols,
            new_columns=names,
            schema_overrides={
                "event_id": pl.Utf8,
                "sqldate": pl.Utf8,
                "actor1_name": pl.Utf8,
                "actor1_country": pl.Utf8,
                "actor2_name": pl.Utf8,
                "actor2_country": pl.Utf8,
                "event_root_code": pl.Utf8,
                "num_mentions": pl.Int64,
                "geo_fullname": pl.Utf8,
                "geo_fips": pl.Utf8,
                "geo_lat": pl.Float64,
                "geo_lon": pl.Float64,
                "dateadded": pl.Utf8,
                "source_url": pl.Utf8,
            },
            ignore_errors=True,
            truncate_ragged_lines=True,
            quote_char=None,
        )
        return df
    except (pl.exceptions.PolarsError, ValueError, OSError):
        return pl.DataFrame()


def parse_gdelt_gkg_csv(
    raw_zip: bytes, target_urls: set[str]
) -> dict[str, dict[str, str]]:
    """Extract headline, V2Persons, and V2Organizations for matching article URLs."""
    if not target_urls:
        return {}
    tsv_bytes = _read_zip_tsv_bytes(raw_zip)
    if not tsv_bytes:
        return {}

    metadata: dict[str, dict[str, str]] = {}
    # Stream line-by-line so only matching URLs are parsed (~10x faster and tiny RAM)
    text = tsv_bytes.decode("utf-8", errors="replace")
    for line in text.splitlines():
        parts = line.split("\t")
        if len(parts) < 15:
            continue
        url = parts[4].strip()
        if url not in target_urls:
            continue
        if url in metadata:
            continue
        v2_locations = parts[10] if len(parts) > 10 else ""
        v2_persons = parts[12] if len(parts) > 12 else ""
        v2_orgs = parts[14] if len(parts) > 14 else ""
        extras = parts[26] if len(parts) > 26 else ""
        metadata[url] = {
            "v2_locations": v2_locations,
            "v2_persons": v2_persons,
            "v2_orgs": v2_orgs,
            "extras": extras,
        }
    return metadata


def parse_gdelt_mentions_csv(
    raw_zip: bytes,
    target_event_ids: set[str],
    *,
    max_per_event: int = 12,
) -> dict[str, list[tuple[str, str | None]]]:
    """Extract real article mention URLs for matching GlobalEventIDs from mentions.CSV.zip."""
    if not target_event_ids:
        return {}
    tsv_bytes = _read_zip_tsv_bytes(raw_zip)
    if not tsv_bytes:
        return {}

    mentions: dict[str, list[tuple[str, str | None]]] = {}
    seen_urls: dict[str, set[str]] = {}
    text = tsv_bytes.decode("utf-8", errors="replace")
    for line in text.splitlines():
        parts = line.split("\t")
        if len(parts) < 6:
            continue
        ev_id = parts[0].strip()
        if ev_id not in target_event_ids:
            continue
        url = parts[5].strip()
        if not url.startswith(("http://", "https://")):
            continue
        ev_seen = seen_urls.setdefault(ev_id, set())
        if url in ev_seen or len(ev_seen) >= max_per_event:
            continue
        ev_seen.add(url)
        mention_ts = parts[2].strip() or None
        mentions.setdefault(ev_id, []).append((url, mention_ts))
    return mentions


def generate_slice_timestamps(
    latest_ts: str,
    *,
    lookback_hours: float,
    max_slices: int,
    after_ts: str | None = None,
) -> list[str]:
    """Generate deterministic 15-minute GDELT slice timestamps newest-first."""
    latest_dt = datetime.strptime(latest_ts, "%Y%m%d%H%M%S").replace(tzinfo=UTC)
    cutoff_dt = latest_dt - timedelta(hours=lookback_hours)
    if after_ts:
        try:
            wm_dt = datetime.strptime(after_ts, "%Y%m%d%H%M%S").replace(tzinfo=UTC)
            cutoff_dt = max(cutoff_dt, wm_dt)
        except ValueError:
            pass

    slices: list[str] = []
    cursor = latest_dt
    while cursor > cutoff_dt and len(slices) < max_slices:
        ts_str = cursor.strftime("%Y%m%d%H%M%S")
        if after_ts and ts_str <= after_ts:
            break
        slices.append(ts_str)
        cursor -= timedelta(minutes=15)
    return slices


def generate_slice_timestamps_for_window(
    start_ts: str,
    end_ts: str,
    *,
    max_slices: int = 96,
    step_minutes: int = 15,
) -> list[str]:
    """Generate GDELT timestamps oldest-first within (start_ts, end_ts] at `step_minutes` cadence."""
    start_dt = datetime.strptime(start_ts, "%Y%m%d%H%M%S").replace(tzinfo=UTC)
    end_dt = datetime.strptime(end_ts, "%Y%m%d%H%M%S").replace(tzinfo=UTC)
    if end_dt <= start_dt:
        return []

    step = timedelta(minutes=max(15, step_minutes))
    cursor = start_dt + step
    slices: list[str] = []
    while cursor <= end_dt and len(slices) < max_slices:
        slices.append(cursor.strftime("%Y%m%d%H%M%S"))
        cursor += step
    return slices


def _filter_and_balance_gdelt_events(
    df: pl.DataFrame,
    gdelt_cfg: GdeltSourceConfig,
    resolved_filter: ResolvedFilter,
    *,
    cap: int,
) -> pl.DataFrame:
    """Filter GDELT export rows by scope & mentions with optional European priority balancing."""
    is_eu_expr = (
        pl.col("geo_fips").is_in(_EUROPE_FIPS)
        | pl.col("actor1_country").is_in(_EUROPE_ISO3)
        | pl.col("actor2_country").is_in(_EUROPE_ISO3)
    )
    mentions_col = pl.col("num_mentions").fill_null(0)
    if gdelt_cfg.europe_min_mentions is not None:
        mentions_ok = (is_eu_expr & (mentions_col >= gdelt_cfg.europe_min_mentions)) | (
            ~is_eu_expr & (mentions_col >= gdelt_cfg.min_mentions)
        )
    else:
        mentions_ok = mentions_col >= gdelt_cfg.min_mentions

    filtered = df.filter(
        pl.col("source_url").is_not_null()
        & pl.col("source_url").str.starts_with("http")
        & mentions_ok
    )
    if not resolved_filter.is_worldwide:
        fips_list = list(resolved_filter.country_fips)
        iso3_list = list(resolved_filter.country_iso3)
        filtered = filtered.filter(
            pl.col("geo_fips").is_in(fips_list)
            | pl.col("actor1_country").is_in(iso3_list)
            | pl.col("actor2_country").is_in(iso3_list)
        )

    if filtered.height == 0:
        return filtered

    # Deduplicate by source_url, preferring European stories when EU priority is configured
    prioritize_eu = (
        gdelt_cfg.europe_min_mentions is not None or gdelt_cfg.max_us_share is not None
    )
    if prioritize_eu:
        filtered = (
            filtered.with_columns(is_eu_expr.cast(pl.Int8).alias("_eu_prio"))
            .sort(["_eu_prio", "num_mentions", "dateadded"], descending=True)
            .unique(subset=["source_url"], keep="first")
            .sort(["_eu_prio", "num_mentions", "dateadded"], descending=True)
            .drop("_eu_prio")
        )
    else:
        filtered = (
            filtered.sort(["num_mentions", "dateadded"], descending=True)
            .unique(subset=["source_url"], keep="first")
            .sort(["num_mentions", "dateadded"], descending=True)
        )

    # Cap US share relative to actual non-US volume so Europe always leads on every slice
    has_non_us_scope = resolved_filter.is_worldwide or any(
        cc != "US" for cc in resolved_filter.country_iso2
    )
    if gdelt_cfg.max_us_share is not None and has_non_us_scope and cap > 0:
        us_mask = pl.col("geo_fips") == "US"
        non_us_df = filtered.filter(~us_mask.fill_null(False))
        us_df = filtered.filter(us_mask.fill_null(False))
        share = gdelt_cfg.max_us_share
        non_us_take = non_us_df.head(cap)
        if share <= 0.0:
            us_cap = 0
        elif share >= 1.0:
            us_cap = cap
        elif non_us_take.height > 0:
            rel_cap = int(non_us_take.height * share / (1.0 - share))
            us_cap = min(int(cap * share), max(1, rel_cap))
        else:
            us_cap = min(10, int(cap * share))
        remaining = max(0, cap - non_us_take.height)
        us_take = us_df.head(min(us_cap, remaining))
        parts = [p for p in (non_us_take, us_take) if p.height > 0]
        return pl.concat(parts, how="vertical_relaxed") if parts else filtered.head(0)

    return filtered.head(cap)


class GdeltClient:
    """Async client for GDELT 2.0 15-minute Events and GKG feeds with backoff retries."""

    def __init__(
        self,
        fetch_config: FetchConfig,
        *,
        http_client: httpx.AsyncClient | None = None,
        wikipedia_client: WikipediaClient | None = None,
        retry_policy: RetryPolicy | None = None,
        lastupdate_url: str = GDELT_LASTUPDATE_URL,
        base_url: str = GDELT_BASE_URL,
    ) -> None:
        self._cfg = fetch_config
        self._wiki_client = wikipedia_client
        self._retry_policy = retry_policy or RetryPolicy(
            max_attempts=4, base_delay_seconds=1.0, max_delay_seconds=20.0
        )
        self._lastupdate_url = lastupdate_url
        self._base_url = base_url.rstrip("/")
        self._owns_client = http_client is None
        self._client = http_client or httpx.AsyncClient(
            timeout=fetch_config.timeout_seconds,
            headers={"User-Agent": fetch_config.user_agent},
            follow_redirects=True,
        )

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *args: object) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        if self._owns_client:
            await self._client.aclose()

    async def fetch_latest_timestamp(self) -> str | None:
        async def _get() -> str | None:
            resp = await self._client.get(self._lastupdate_url)
            resp.raise_for_status()
            match = _TIMESTAMP_RE.search(resp.text)
            return match.group(1) if match else None

        return await retry_async(
            _get,
            policy=self._retry_policy,
            retry_on=(httpx.HTTPError, httpx.TimeoutException),
        )

    async def _download_bytes(self, url: str) -> bytes | None:
        async def _get() -> bytes | None:
            resp = await self._client.get(url)
            if resp.status_code == 404:
                return None
            if resp.status_code == 429 or resp.status_code >= 500:
                resp.raise_for_status()
            resp.raise_for_status()
            return resp.content

        try:
            return await retry_async(
                _get,
                policy=self._retry_policy,
                retry_on=(httpx.HTTPError, httpx.TimeoutException),
            )
        except (httpx.HTTPError, httpx.TimeoutException):
            return None

    async def fetch_single_slice_dataset(
        self,
        slice_ts: str,
        gdelt_cfg: GdeltSourceConfig,
        resolved_filter: ResolvedFilter,
        *,
        known_by_name: dict[tuple[str, str], str] | None = None,
        fetched_at: datetime | None = None,
    ) -> tuple[TransformedDataset, int]:
        """Fetch and transform a single 15-min GDELT slice (English + optional Translingual)."""
        now = fetched_at or datetime.now(UTC)
        export_urls = [f"{self._base_url}/{slice_ts}.export.CSV.zip"]
        if gdelt_cfg.include_translation:
            export_urls.append(
                f"{self._base_url}/{slice_ts}.translation.export.CSV.zip"
            )
        raw_exports = await asyncio.gather(
            *(self._download_bytes(u) for u in export_urls)
        )
        parsed_frames = [
            parse_gdelt_export_csv(raw) for raw in raw_exports if raw is not None
        ]
        parsed_frames = [f for f in parsed_frames if f.height > 0]
        if not parsed_frames:
            return (
                TransformedDataset(
                    entities=empty_frame(ENTITY_SCHEMA),
                    connections=empty_frame(CONNECTION_SCHEMA),
                    sources=empty_frame(SOURCE_SCHEMA),
                    catalog=empty_frame(CATALOG_SCHEMA),
                ),
                0,
            )

        df = (
            pl.concat(parsed_frames, how="vertical_relaxed")
            if len(parsed_frames) > 1
            else parsed_frames[0]
        ).with_columns(pl.lit(slice_ts).alias("slice_ts"))
        filtered = _filter_and_balance_gdelt_events(
            df, gdelt_cfg, resolved_filter, cap=gdelt_cfg.max_events
        )

        selected_rows: list[dict[str, object]] = []
        urls: set[str] = set()
        event_ids: set[str] = set()
        for row in filtered.iter_rows(named=True):
            c_code, c_name, region, city = _parse_gdelt_geo(
                row["geo_fullname"], row["geo_fips"]
            )
            if not resolved_filter.matches_location(
                country_code=c_code, region=region, city=city
            ):
                continue
            row["parsed_country_code"] = c_code
            row["parsed_country_name"] = c_name
            row["parsed_region"] = region
            row["parsed_city"] = city
            selected_rows.append(row)
            urls.add(str(row["source_url"]))
            event_ids.add(str(row["event_id"]))

        if not selected_rows:
            return (
                TransformedDataset(
                    entities=empty_frame(ENTITY_SCHEMA),
                    connections=empty_frame(CONNECTION_SCHEMA),
                    sources=empty_frame(SOURCE_SCHEMA),
                    catalog=empty_frame(CATALOG_SCHEMA),
                ),
                0,
            )

        # Fetch real article mention URLs from GDELT mentions.CSV.zip (tiny ~80KB)
        mentions_by_event_id: dict[str, list[tuple[str, str | None]]] = {}
        mention_urls = [f"{self._base_url}/{slice_ts}.mentions.CSV.zip"]
        if gdelt_cfg.include_translation:
            mention_urls.append(
                f"{self._base_url}/{slice_ts}.translation.mentions.CSV.zip"
            )
        raw_mentions = await asyncio.gather(
            *(self._download_bytes(u) for u in mention_urls)
        )
        for raw_m in raw_mentions:
            if not raw_m:
                continue
            parsed_m = parse_gdelt_mentions_csv(raw_m, event_ids)
            for ev_id, items in parsed_m.items():
                bucket = mentions_by_event_id.setdefault(ev_id, [])
                existing_u = {u for u, _ in bucket}
                for m_url, m_ts in items:
                    if m_url not in existing_u and len(bucket) < 12:
                        bucket.append((m_url, m_ts))
                        existing_u.add(m_url)
                        urls.add(m_url)

        gkg_by_url: dict[str, dict[str, str]] = {}
        if gdelt_cfg.include_gkg_entities and urls:
            gkg_urls = [f"{self._base_url}/{slice_ts}.gkg.csv.zip"]
            if gdelt_cfg.include_translation:
                gkg_urls.append(f"{self._base_url}/{slice_ts}.translation.gkg.csv.zip")
            raw_gkgs = await asyncio.gather(
                *(self._download_bytes(u) for u in gkg_urls)
            )
            for raw_gkg in raw_gkgs:
                if raw_gkg:
                    gkg_by_url.update(parse_gdelt_gkg_csv(raw_gkg, urls))

        ds = transform_gdelt_rows(
            selected_rows,
            gkg_by_url=gkg_by_url,
            gdelt_cfg=gdelt_cfg,
            known_by_name=known_by_name,
            fetched_at=now,
            mentions_by_event_id=mentions_by_event_id,
        )
        if self._cfg.enrich_wikipedia:
            ds = await enrich_gdelt_dataset_bios(
                ds,
                self._cfg,
                wikipedia_client=self._wiki_client,
                fetched_at=now,
            )
        return ds, len(selected_rows)

    async def fetch_filtered_dataset(
        self,
        gdelt_cfg: GdeltSourceConfig,
        resolved_filter: ResolvedFilter,
        *,
        after_ts: str | None = None,
        known_by_name: dict[tuple[str, str], str] | None = None,
        fetched_at: datetime | None = None,
    ) -> GdeltFetchResult:
        """Fetch, filter, cluster, and transform GDELT 2.0 slices into Caatch tables."""
        now = fetched_at or datetime.now(UTC)
        latest_ts = await self.fetch_latest_timestamp()
        if not latest_ts:
            return GdeltFetchResult(
                dataset=TransformedDataset(
                    entities=empty_frame(ENTITY_SCHEMA),
                    connections=empty_frame(CONNECTION_SCHEMA),
                    sources=empty_frame(SOURCE_SCHEMA),
                    catalog=empty_frame(CATALOG_SCHEMA),
                ),
                slices_fetched=0,
                latest_slice_ts=None,
                matched_events=0,
            )

        slice_ts_list = generate_slice_timestamps(
            latest_ts,
            lookback_hours=gdelt_cfg.lookback_hours,
            max_slices=gdelt_cfg.max_slices,
            after_ts=after_ts,
        )
        if not slice_ts_list:
            return GdeltFetchResult(
                dataset=TransformedDataset(
                    entities=empty_frame(ENTITY_SCHEMA),
                    connections=empty_frame(CONNECTION_SCHEMA),
                    sources=empty_frame(SOURCE_SCHEMA),
                    catalog=empty_frame(CATALOG_SCHEMA),
                ),
                slices_fetched=0,
                latest_slice_ts=latest_ts,
                matched_events=0,
            )

        sem = asyncio.Semaphore(4)

        async def _fetch_export(ts: str) -> tuple[str, pl.DataFrame]:
            async with sem:
                urls_to_get = [f"{self._base_url}/{ts}.export.CSV.zip"]
                if gdelt_cfg.include_translation:
                    urls_to_get.append(
                        f"{self._base_url}/{ts}.translation.export.CSV.zip"
                    )
                raws = await asyncio.gather(
                    *(self._download_bytes(u) for u in urls_to_get)
                )
                sub_frames = [parse_gdelt_export_csv(r) for r in raws if r is not None]
                sub_frames = [f for f in sub_frames if f.height > 0]
                if not sub_frames:
                    return ts, pl.DataFrame()
                merged = (
                    pl.concat(sub_frames, how="vertical_relaxed")
                    if len(sub_frames) > 1
                    else sub_frames[0]
                )
                return ts, merged

        export_results = await asyncio.gather(
            *(_fetch_export(ts) for ts in slice_ts_list)
        )
        non_empty_slices: list[tuple[str, pl.DataFrame]] = [
            (ts, df) for ts, df in export_results if df.height > 0
        ]
        if not non_empty_slices:
            return GdeltFetchResult(
                dataset=TransformedDataset(
                    entities=empty_frame(ENTITY_SCHEMA),
                    connections=empty_frame(CONNECTION_SCHEMA),
                    sources=empty_frame(SOURCE_SCHEMA),
                    catalog=empty_frame(CATALOG_SCHEMA),
                ),
                slices_fetched=0,
                latest_slice_ts=latest_ts,
                matched_events=0,
            )

        # Combine export slices and filter natively in Polars with European priority
        frames: list[pl.DataFrame] = []
        for ts, df in non_empty_slices:
            frames.append(df.with_columns(pl.lit(ts).alias("slice_ts")))
        combined = pl.concat(frames, how="vertical_relaxed")

        filtered = _filter_and_balance_gdelt_events(
            combined, gdelt_cfg, resolved_filter, cap=gdelt_cfg.max_events * 2
        )

        # Apply fine-grained region/city filters if configured
        selected_rows: list[dict[str, object]] = []
        urls_by_slice: dict[str, set[str]] = {}
        event_ids_by_slice: dict[str, set[str]] = {}
        for row in filtered.iter_rows(named=True):
            c_code, c_name, region, city = _parse_gdelt_geo(
                row["geo_fullname"], row["geo_fips"]
            )
            if not resolved_filter.matches_location(
                country_code=c_code, region=region, city=city
            ):
                continue
            row["parsed_country_code"] = c_code
            row["parsed_country_name"] = c_name
            row["parsed_region"] = region
            row["parsed_city"] = city
            selected_rows.append(row)
            ts_key = str(row["slice_ts"])
            urls_by_slice.setdefault(ts_key, set()).add(str(row["source_url"]))
            event_ids_by_slice.setdefault(ts_key, set()).add(str(row["event_id"]))
            if len(selected_rows) >= gdelt_cfg.max_events:
                break

        # Fetch matching mentions slices for real multi-outlet clickable article URLs
        mentions_by_event_id: dict[str, list[tuple[str, str | None]]] = {}
        if event_ids_by_slice:

            async def _fetch_mentions(
                ts: str, ev_ids: set[str]
            ) -> tuple[str, dict[str, list[tuple[str, str | None]]]]:
                async with sem:
                    m_urls = [f"{self._base_url}/{ts}.mentions.CSV.zip"]
                    if gdelt_cfg.include_translation:
                        m_urls.append(
                            f"{self._base_url}/{ts}.translation.mentions.CSV.zip"
                        )
                    raws = await asyncio.gather(
                        *(self._download_bytes(u) for u in m_urls)
                    )
                    merged_m: dict[str, list[tuple[str, str | None]]] = {}
                    for raw in raws:
                        if not raw:
                            continue
                        for ev_id, items in parse_gdelt_mentions_csv(
                            raw, ev_ids
                        ).items():
                            bucket = merged_m.setdefault(ev_id, [])
                            existing_u = {u for u, _ in bucket}
                            for m_url, m_ts in items:
                                if m_url not in existing_u and len(bucket) < 12:
                                    bucket.append((m_url, m_ts))
                                    existing_u.add(m_url)
                    return ts, merged_m

            mention_parts = await asyncio.gather(
                *(_fetch_mentions(ts, evs) for ts, evs in event_ids_by_slice.items())
            )
            for ts_key, part in mention_parts:
                for ev_id, items in part.items():
                    bucket = mentions_by_event_id.setdefault(ev_id, [])
                    existing_u = {u for u, _ in bucket}
                    for m_url, m_ts in items:
                        if m_url not in existing_u and len(bucket) < 12:
                            bucket.append((m_url, m_ts))
                            existing_u.add(m_url)
                            urls_by_slice.setdefault(ts_key, set()).add(m_url)

        # Fetch matching GKG slices (English + optional Translingual) for headlines, people, and orgs
        gkg_by_url: dict[str, dict[str, str]] = {}
        if gdelt_cfg.include_gkg_entities and urls_by_slice:

            async def _fetch_gkg(ts: str, urls: set[str]) -> dict[str, dict[str, str]]:
                async with sem:
                    gkg_urls = [f"{self._base_url}/{ts}.gkg.csv.zip"]
                    if gdelt_cfg.include_translation:
                        gkg_urls.append(
                            f"{self._base_url}/{ts}.translation.gkg.csv.zip"
                        )
                    raws = await asyncio.gather(
                        *(self._download_bytes(u) for u in gkg_urls)
                    )
                    merged_gkg: dict[str, dict[str, str]] = {}
                    for raw in raws:
                        if raw:
                            merged_gkg.update(parse_gdelt_gkg_csv(raw, urls))
                    return merged_gkg

            gkg_parts = await asyncio.gather(
                *(_fetch_gkg(ts, urls) for ts, urls in urls_by_slice.items())
            )
            for gkg_part in gkg_parts:
                gkg_by_url.update(gkg_part)

        dataset = transform_gdelt_rows(
            selected_rows,
            gkg_by_url=gkg_by_url,
            gdelt_cfg=gdelt_cfg,
            known_by_name=known_by_name,
            fetched_at=now,
            mentions_by_event_id=mentions_by_event_id,
        )
        if self._cfg.enrich_wikipedia:
            dataset = await enrich_gdelt_dataset_bios(
                dataset,
                self._cfg,
                wikipedia_client=self._wiki_client,
                fetched_at=now,
            )
        return GdeltFetchResult(
            dataset=dataset,
            slices_fetched=len(non_empty_slices),
            latest_slice_ts=latest_ts,
            matched_events=len(selected_rows),
        )


def transform_gdelt_rows(
    event_rows: list[dict[str, object]],
    *,
    gkg_by_url: dict[str, dict[str, str]],
    gdelt_cfg: GdeltSourceConfig,
    known_by_name: dict[tuple[str, str], str] | None = None,
    fetched_at: datetime | None = None,
    mentions_by_event_id: dict[str, list[tuple[str, str | None]]] | None = None,
) -> TransformedDataset:
    """Normalize filtered GDELT events + GKG people/orgs/places into Caatch Parquet tables."""
    now = fetched_at or datetime.now(UTC)
    now_naive = now.replace(tzinfo=None)
    ingest_date = now.date()
    name_index = dict(known_by_name or {})

    entity_records: list[dict[str, object]] = []
    connection_records: list[dict[str, object]] = []
    source_records: list[dict[str, object]] = []
    catalog_records: list[dict[str, object]] = []
    seen_event_clusters: dict[str, str] = {}
    pub_engine = PublicationEngine(fetched_at=now)

    def _resolve_or_create_entity(
        *,
        entity_type: str,
        name: str,
        source_prefix: str,
        external_key: str,
        description: str | None = None,
        country_code: str | None = None,
        country_name: str | None = None,
        region: str | None = None,
        city: str | None = None,
        latitude: float | None = None,
        longitude: float | None = None,
        place_kind: str | None = None,
        occurred_at: datetime | None = None,
    ) -> tuple[str, bool]:
        """Return (entity_id, is_existing_catalog_match)."""
        norm = normalize_entity_name(name)
        existing_id = name_index.get((entity_type, norm))
        if existing_id is not None:
            return existing_id, True

        eid = entity_uuid(source_prefix, external_key)
        name_index[(entity_type, norm)] = eid
        entity_records.append(
            {
                "id": eid,
                "entity_type": entity_type,
                "external_id": f"{source_prefix}:{external_key}",
                "name": name,
                "description": description,
                "url": None,
                "publisher": None,
                "country_code": country_code,
                "country_name": country_name,
                "region": region,
                "city": city,
                "latitude": latitude,
                "longitude": longitude,
                "place_kind": place_kind,
                "occurred_at": occurred_at,
                "ended_at": None,
                "published_at": None,
                "source_updated_at": None,
                "ingested_at": now_naive,
                "updated_at": now,
                "ingest_date": ingest_date,
            }
        )
        return eid, False

    # Precompute known non-person names (places & organizations) so GDELT NER never promotes them as people
    known_non_persons: set[str] = {
        norm_name
        for (etype, norm_name) in name_index
        if etype in {"place", "organization"}
    }

    for row in event_rows:
        source_url = str(row["source_url"])
        event_ext_id = str(row["event_id"])
        # Separate event date (SQLDATE) from article publication timestamp (DATEADDED)
        raw_sqldate = str(row["sqldate"]) if row.get("sqldate") else None
        raw_dateadded = str(row["dateadded"]) if row.get("dateadded") else None
        article_published_at = _parse_gdelt_datetime(raw_dateadded, raw_sqldate)
        occurred_at = (
            _parse_gdelt_datetime(None, raw_sqldate)
            if raw_sqldate
            and raw_dateadded
            and raw_sqldate.strip()[:8] != raw_dateadded.strip()[:8]
            else article_published_at
        )
        c_code = (
            str(row["parsed_country_code"]) if row.get("parsed_country_code") else None
        )
        c_name = (
            str(row["parsed_country_name"]) if row.get("parsed_country_name") else None
        )
        region = str(row["parsed_region"]) if row.get("parsed_region") else None
        city = str(row["parsed_city"]) if row.get("parsed_city") else None
        raw_lat = row.get("geo_lat")
        raw_lon = row.get("geo_lon")
        lat = float(raw_lat) if isinstance(raw_lat, (int, float)) else None
        lon = float(raw_lon) if isinstance(raw_lon, (int, float)) else None

        gkg = gkg_by_url.get(source_url, {})
        headline = _extract_page_title(gkg.get("extras"))
        root_code = str(row.get("event_root_code") or "")[:2]
        action_label = CAMEO_ROOT_LABELS.get(root_code, "Political event")

        actor1 = _clean_text(str(row.get("actor1_name") or ""), max_len=60)
        actor2 = _clean_text(str(row.get("actor2_name") or ""), max_len=60)
        loc_display = ", ".join(p for p in (city, c_name) if p)

        if headline:
            event_name = headline
        elif actor1 and actor2:
            event_name = _clean_text(
                f"{action_label}: {actor1} & {actor2}"
                + (f" ({loc_display})" if loc_display else "")
            )
        elif actor1:
            event_name = _clean_text(
                f"{action_label} involving {actor1}"
                + (f" ({loc_display})" if loc_display else "")
            )
        else:
            event_name = _clean_text(
                f"{action_label}" + (f" in {loc_display}" if loc_display else "")
            )

        # Cluster identical headlines on the same day + country into one Event with multiple sources
        day_str = occurred_at.strftime("%Y-%m-%d") if occurred_at else "unknown"
        cluster_key = (
            f"{day_str}|{c_code or ''}|{normalize_entity_name(event_name)[:80]}"
        )
        if cluster_key in seen_event_clusters:
            event_id = seen_event_clusters[cluster_key]
        else:
            event_id = entity_uuid("gdelt_event", cluster_key)
            seen_event_clusters[cluster_key] = event_id
            desc_parts = [action_label]
            if loc_display:
                desc_parts.append(loc_display)
            event_desc = " · ".join(desc_parts)

            entity_records.append(
                {
                    "id": event_id,
                    "entity_type": "event",
                    "external_id": f"gdelt:{event_ext_id}",
                    "name": event_name,
                    "description": event_desc,
                    "url": None,
                    "publisher": None,
                    "country_code": c_code,
                    "country_name": c_name,
                    "region": region,
                    "city": city,
                    "latitude": lat,
                    "longitude": lon,
                    "place_kind": None,
                    "occurred_at": occurred_at,
                    "ended_at": None,
                    "published_at": None,
                    "source_updated_at": None,
                    "ingested_at": now_naive,
                    "updated_at": now,
                    "ingest_date": ingest_date,
                }
            )
            catalog_records.append(
                {
                    "source_name": "gdelt",
                    "external_id": f"gdelt:{event_ext_id}",
                    "entity_id": event_id,
                    "entity_type": "event",
                    "revision_id": str(row.get("slice_ts") or ""),
                    "upstream_modified": day_str,
                    "content_hash": content_hash(
                        {
                            "id": event_id,
                            "name": event_name,
                            "country": c_code,
                            "city": city,
                        }
                    ),
                    "last_fetched_at": now,
                    "status": "active",
                }
            )

        # News article provenance link + first-class Publication entity mentioning the event
        domain = _domain_label(source_url)
        pub_id = pub_engine.register_publication(
            url=source_url,
            title=event_name,
            published_at=article_published_at,
            description=f"{action_label} · {loc_display}"
            if loc_display
            else action_label,
            source_name="gdelt_news",
            external_id=f"gdelt_pub:{event_ext_id}",
            revision_id=str(row.get("slice_ts") or ""),
            country_code=c_code,
            country_name=c_name,
            region=region,
            city=city,
            latitude=lat,
            longitude=lon,
        )
        if pub_id:
            pub_engine.link_mention(
                publication_id=pub_id,
                target_id=event_id,
                target_type="event",
                description="Reports on event",
                source_url=source_url,
                source_name="gdelt_news",
                revision_id=str(row.get("slice_ts") or ""),
                published_at=article_published_at,
            )
        source_records.append(
            {
                "id": source_uuid("event", event_id, "gdelt_news", source_url),
                "target_type": "event",
                "target_id": event_id,
                "source_name": "gdelt_news",
                "external_id": event_ext_id,
                "url": source_url,
                "title": f"{domain}: {event_name[:120]}",
                "revision_id": str(row.get("slice_ts") or ""),
                "published_at": article_published_at,
                "source_updated_at": None,
                "fetched_at": now,
                "ingest_date": ingest_date,
            }
        )

        # Register any additional real article mentions from GDELT mentions.CSV.zip
        for extra_url, extra_ts in (mentions_by_event_id or {}).get(event_ext_id, ()):
            if extra_url == source_url:
                continue
            extra_gkg = gkg_by_url.get(extra_url, {})
            extra_title = _extract_page_title(extra_gkg.get("extras")) or event_name
            extra_pub_dt = (
                _parse_gdelt_datetime(extra_ts, raw_sqldate)
                if extra_ts
                else article_published_at
            )
            extra_domain = _domain_label(extra_url)
            extra_pub_id = pub_engine.register_publication(
                url=extra_url,
                title=extra_title,
                published_at=extra_pub_dt,
                description=f"{action_label} · {loc_display}"
                if loc_display
                else action_label,
                source_name="gdelt_news",
                revision_id=str(row.get("slice_ts") or ""),
                country_code=c_code,
                country_name=c_name,
                region=region,
                city=city,
                latitude=lat,
                longitude=lon,
            )
            if extra_pub_id:
                pub_engine.link_mention(
                    publication_id=extra_pub_id,
                    target_id=event_id,
                    target_type="event",
                    description="Reports on event",
                    source_url=extra_url,
                    source_name="gdelt_news",
                    revision_id=str(row.get("slice_ts") or ""),
                    published_at=extra_pub_dt,
                )
            source_records.append(
                {
                    "id": source_uuid("event", event_id, "gdelt_news", extra_url),
                    "target_type": "event",
                    "target_id": event_id,
                    "source_name": "gdelt_news",
                    "external_id": event_ext_id,
                    "url": extra_url,
                    "title": f"{extra_domain}: {extra_title[:120]}",
                    "revision_id": str(row.get("slice_ts") or ""),
                    "published_at": extra_pub_dt,
                    "source_updated_at": None,
                    "fetched_at": now,
                    "ingest_date": ingest_date,
                }
            )

        # Link canonical Place entity (city or country)
        place_name = city or region or c_name
        if place_name:
            p_kind = "city" if city else ("region" if region else "country")
            place_key = f"{c_code or 'XX'}:{p_kind}:{normalize_entity_name(place_name)}"
            place_id, _ = _resolve_or_create_entity(
                entity_type="place",
                name=place_name,
                source_prefix="gdelt_place",
                external_key=place_key,
                description=f"{p_kind.title()} in {c_name}"
                if c_name and place_name != c_name
                else c_name,
                country_code=c_code,
                country_name=c_name,
                region=region,
                city=city,
                latitude=lat,
                longitude=lon,
                place_kind=p_kind,
            )
            cid = connection_uuid(event_id, place_id, "LOCATED_IN", None, None)
            connection_records.append(
                {
                    "id": cid,
                    "source_id": event_id,
                    "target_id": place_id,
                    "label": "LOCATED_IN",
                    "description": "Event location",
                    "start_time": None,
                    "end_time": None,
                    "updated_at": now,
                    "ingest_date": ingest_date,
                }
            )

        # Link named people from GKG to this fresh event (preferring existing Wikidata people!)
        # Cross-check against V2Locations, ActionGeo, V2Organizations, and known places/orgs
        # so GDELT NER place/org false positives (e.g. "Los Angeles", "Atlantic Ocean") are rejected.
        org_names = _parse_v2_names(
            gkg.get("v2_orgs"),
            max_items=gdelt_cfg.max_orgs_per_event,
            is_person=False,
        )
        article_locations = _extract_gkg_location_names(gkg.get("v2_locations"))
        for geo_part in (city, region, c_name):
            if geo_part:
                article_locations.add(normalize_entity_name(geo_part))
        article_orgs = {normalize_entity_name(o) for o in org_names}
        excluded_person_norms = known_non_persons | article_locations | article_orgs

        people_names = _parse_v2_names(
            gkg.get("v2_persons"),
            max_items=gdelt_cfg.max_people_per_event,
            is_person=True,
            excluded_norms=excluded_person_norms,
        )

        # Create/link organizations mentioned alongside the event
        org_ids: list[str] = []
        for org_name in org_names:
            norm_org = normalize_entity_name(org_name)
            org_id, matched_existing = _resolve_or_create_entity(
                entity_type="organization",
                name=org_name,
                source_prefix="gdelt_org",
                external_key=norm_org,
                description=None,
                country_code=c_code,
                country_name=c_name,
                region=region,
                city=city,
            )
            org_ids.append(org_id)
            if pub_id:
                pub_engine.link_mention(
                    publication_id=pub_id,
                    target_id=org_id,
                    target_type="organization",
                    description="Mentions organization",
                    source_url=source_url,
                    source_name="gdelt_news",
                    revision_id=str(row.get("slice_ts") or ""),
                    published_at=article_published_at,
                )
            if not matched_existing:
                source_records.append(
                    {
                        "id": source_uuid(
                            "organization", org_id, "gdelt_news", source_url
                        ),
                        "target_type": "organization",
                        "target_id": org_id,
                        "source_name": "gdelt_news",
                        "external_id": event_ext_id,
                        "url": source_url,
                        "title": f"{domain}: {event_name[:120]}",
                        "revision_id": str(row.get("slice_ts") or ""),
                        "published_at": article_published_at,
                        "source_updated_at": None,
                        "fetched_at": now,
                        "ingest_date": ingest_date,
                    }
                )

        for person_name in people_names:
            norm_person = normalize_entity_name(person_name)
            person_id, matched_existing = _resolve_or_create_entity(
                entity_type="person",
                name=person_name,
                source_prefix="gdelt_person",
                external_key=norm_person,
                description=None,
                country_code=c_code,
                country_name=c_name,
                region=region,
                city=city,
            )
            # Person ATTENDED / involved in recent Event
            cid = connection_uuid(person_id, event_id, "ATTENDED", None, None)
            connection_records.append(
                {
                    "id": cid,
                    "source_id": person_id,
                    "target_id": event_id,
                    "label": "ATTENDED",
                    "description": f"News coverage ({action_label})",
                    "start_time": None,
                    "end_time": None,
                    "updated_at": now,
                    "ingest_date": ingest_date,
                }
            )
            if pub_id:
                pub_engine.link_mention(
                    publication_id=pub_id,
                    target_id=person_id,
                    target_type="person",
                    description="Mentions person",
                    source_url=source_url,
                    source_name="gdelt_news",
                    revision_id=str(row.get("slice_ts") or ""),
                    published_at=article_published_at,
                )
            source_records.append(
                {
                    "id": source_uuid("connection", cid, "gdelt_news", source_url),
                    "target_type": "connection",
                    "target_id": cid,
                    "source_name": "gdelt_news",
                    "external_id": event_ext_id,
                    "url": source_url,
                    "title": f"{domain}: {event_name[:120]}",
                    "revision_id": str(row.get("slice_ts") or ""),
                    "published_at": article_published_at,
                    "source_updated_at": None,
                    "fetched_at": now,
                    "ingest_date": ingest_date,
                }
            )
            if not matched_existing:
                source_records.append(
                    {
                        "id": source_uuid(
                            "person", person_id, "gdelt_news", source_url
                        ),
                        "target_type": "person",
                        "target_id": person_id,
                        "source_name": "gdelt_news",
                        "external_id": event_ext_id,
                        "url": source_url,
                        "title": f"{domain}: {event_name[:120]}",
                        "revision_id": str(row.get("slice_ts") or ""),
                        "published_at": article_published_at,
                        "source_updated_at": None,
                        "fetched_at": now,
                        "ingest_date": ingest_date,
                    }
                )

    # Merge PublicationEngine outputs (first-class Publication entities + MENTIONS links)
    entity_records.extend(pub_engine.entity_records)
    connection_records.extend(pub_engine.connection_records)
    source_records.extend(pub_engine.source_records)
    catalog_records.extend(pub_engine.catalog_records)

    entities_df = (
        pl.DataFrame(entity_records, schema=ENTITY_SCHEMA)
        .sort("updated_at")
        .unique(subset=["id"], keep="last")
        if entity_records
        else empty_frame(ENTITY_SCHEMA)
    )
    connections_df = (
        pl.DataFrame(connection_records, schema=CONNECTION_SCHEMA)
        .sort("updated_at")
        .unique(subset=["id"], keep="last")
        if connection_records
        else empty_frame(CONNECTION_SCHEMA)
    )
    sources_df = (
        pl.DataFrame(source_records, schema=SOURCE_SCHEMA)
        .sort("fetched_at")
        .unique(subset=["id"], keep="last")
        if source_records
        else empty_frame(SOURCE_SCHEMA)
    )
    catalog_df = (
        pl.DataFrame(catalog_records, schema=CATALOG_SCHEMA)
        .sort("last_fetched_at")
        .unique(subset=["source_name", "external_id"], keep="last")
        if catalog_records
        else empty_frame(CATALOG_SCHEMA)
    )

    return TransformedDataset(
        entities=entities_df,
        connections=connections_df,
        sources=sources_df,
        catalog=catalog_df,
    )


def _is_wikipedia_disambiguation(extract: str) -> bool:
    head = extract[:200].lower()
    return "may refer to:" in head or "can refer to:" in head


async def enrich_gdelt_dataset_bios(
    dataset: TransformedDataset,
    fetch_config: FetchConfig,
    *,
    wikipedia_client: WikipediaClient | None = None,
    fetched_at: datetime | None = None,
) -> TransformedDataset:
    """Enrich newly discovered GDELT people & organizations with real Wikipedia bios."""
    if not fetch_config.enrich_wikipedia or dataset.entities.height == 0:
        return dataset

    candidates = dataset.entities.filter(
        pl.col("entity_type").cast(pl.Utf8).is_in(["person", "organization"])
        & (
            pl.col("description").is_null()
            | (pl.col("description").str.strip_chars() == "")
        )
    )
    if candidates.height == 0:
        return dataset

    names = [str(n) for n in candidates["name"].unique().to_list() if n]
    if not names:
        return dataset

    if wikipedia_client is not None:
        summaries = await wikipedia_client.fetch_summaries(names)
    else:
        async with WikipediaClient(fetch_config) as wiki:
            summaries = await wiki.fetch_summaries(names)

    valid_bios = {
        name: summary
        for name, summary in summaries.items()
        if summary.extract
        and len(summary.extract) >= 25
        and not _is_wikipedia_disambiguation(summary.extract)
    }
    if not valid_bios:
        return dataset

    now = fetched_at or datetime.now(UTC)
    ingest_date = now.date()

    rejected_person_ids: set[str] = set()
    updated_entities: list[dict[str, object]] = []
    new_source_rows: list[dict[str, object]] = []
    for row in dataset.entities.to_dicts():
        etype = str(row["entity_type"])
        name = str(row["name"])
        desc = row.get("description")
        ext_id = str(row.get("external_id") or "")
        if (
            etype == "person"
            and ext_id.startswith("gdelt_person:")
            and name in valid_bios
            and is_non_human_wikipedia_extract(valid_bios[name].extract)
        ):
            # Wikipedia proved this GDELT NER candidate is a country/place/org/product, not a person
            rejected_person_ids.add(str(row["id"]))
            continue
        if (
            etype in ("person", "organization")
            and (desc is None or not str(desc).strip())
            and name in valid_bios
        ):
            bio = valid_bios[name]
            row["description"] = (bio.extract or "")[:600]
            url = bio.permalink_url or bio.url
            new_source_rows.append(
                {
                    "id": source_uuid(etype, str(row["id"]), "wikipedia", url),
                    "target_type": etype,
                    "target_id": str(row["id"]),
                    "source_name": "wikipedia",
                    "external_id": bio.title,
                    "url": url,
                    "title": f"Wikipedia: {bio.title}",
                    "revision_id": bio.revision_id,
                    "published_at": None,
                    "source_updated_at": None,
                    "fetched_at": now,
                    "ingest_date": ingest_date,
                }
            )
        updated_entities.append(row)

    entities_df = (
        pl.DataFrame(updated_entities, schema=ENTITY_SCHEMA)
        if updated_entities
        else empty_frame(ENTITY_SCHEMA)
    )
    connections_df = dataset.connections
    sources_df = dataset.sources
    catalog_df = dataset.catalog
    if rejected_person_ids:
        rejected_list = list(rejected_person_ids)
        if connections_df.height > 0:
            dropped_conn_ids = connections_df.filter(
                pl.col("source_id").is_in(rejected_list)
                | pl.col("target_id").is_in(rejected_list)
            )["id"].to_list()
            connections_df = connections_df.filter(
                ~pl.col("source_id").is_in(rejected_list)
                & ~pl.col("target_id").is_in(rejected_list)
            )
        else:
            dropped_conn_ids = []
        drop_src_targets = rejected_list + dropped_conn_ids
        if sources_df.height > 0 and drop_src_targets:
            sources_df = sources_df.filter(~pl.col("target_id").is_in(drop_src_targets))
        if catalog_df.height > 0:
            catalog_df = catalog_df.filter(~pl.col("entity_id").is_in(rejected_list))
    if new_source_rows:
        added_sources = pl.DataFrame(new_source_rows, schema=SOURCE_SCHEMA)
        sources_df = (
            pl.concat([sources_df, added_sources], how="vertical")
            .sort("fetched_at")
            .unique(subset=["id"], keep="last")
        )

    return TransformedDataset(
        entities=entities_df,
        connections=connections_df,
        sources=sources_df,
        catalog=catalog_df,
    )
