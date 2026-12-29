"""20–30 Year Polish Historical Timeline & Press Backfill Pipeline (`1996–2026`).

Builds rich, verifiable chronological timelines for Polish politicians, public figures,
institutions, and major national events by combining four free, authoritative sources:

1. **English Wikipedia Year-in-Poland Chronologies (`YYYY_in_Poland`)**:
   Curated dated Polish events + `Incumbents` officeholders (President, Prime Minister,
   Marshals) + inline press `<ref>{{cite news/web}}</ref>` citations.
2. **Polish Wikipedia Year Chronologies (`pl.wikipedia.org/wiki/YYYY`, `Wydarzenia w Polsce`)**:
   Dense day-by-day Polish national chronology (~100 KB/year) with wikilinked Polish
   actors and original Polish press citations (`PAP`, `Onet`, `TVN24`, `Wyborcza`,
   `Rzeczpospolita`, `Polskie Radio`, `Dziennik Ustaw`), mapping Polish wiki titles to
   canonical catalog entities cleanly.
3. **Sejm RP Official Open Data API (`Terms 3–10`, 1997–2026)**:
   All Polish MPs, parliamentary clubs/parties, committees, constituencies, and sittings
   with exact parliamentary term start/end timestamps (`MEMBER_OF` timeline intervals).
4. **English Wikipedia `Portal:Current_events` (Poland-scoped, 2006–2026)** &
   **GDELT 1.0 Historical Press Archives (`2013-04`–`2026`, daily `SOURCEURL` files)**:
   Historical Polish & international press articles promoted into first-class `Publication`
   entities linked via `MENTIONS` to dated `Event` nodes and participating Polish people.

Streams year-by-year / term-by-term in bounded memory, persists every dataset to
partitioned Parquet under `<data_dir>/poland_history/` for full reproducibility, and
bulk-loads directly into CockroachDB/PostgreSQL with automatic retry & ECS ELK logging.
"""

from __future__ import annotations

import asyncio
import csv
import io
import logging
import re
import time
import uuid
import zipfile
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from pathlib import Path
from typing import Any
from urllib.parse import quote, unquote, urlparse

import asyncpg
import httpx
import polars as pl

from caatch_pipelines.config import FetchConfig, SejmSourceConfig
from caatch_pipelines.ids import connection_uuid, content_hash, entity_uuid, source_uuid
from caatch_pipelines.loader import _load_postgres_or_cockroach
from caatch_pipelines.logging_utils import emit_pipeline_stage_log, pipeline_log_context
from caatch_pipelines.publications import PublicationEngine
from caatch_pipelines.retry import RetryPolicy, retry_async
from caatch_pipelines.schemas import (
    CATALOG_SCHEMA,
    CONNECTION_SCHEMA,
    ENTITY_SCHEMA,
    SOURCE_SCHEMA,
    empty_frame,
)
from caatch_pipelines.sources.gdelt import normalize_entity_name
from caatch_pipelines.sources.sejm import SEJM_TERM_DATES, SejmClient
from caatch_pipelines.sources.wiki_current_events import WikiCurrentEventsClient
from caatch_pipelines.text_utils import clean_display_text
from caatch_pipelines.transform import TransformedDataset

_logger = logging.getLogger("caatch_pipelines.poland_history")

EN_WIKI_API = "https://en.wikipedia.org/w/api.php"
PL_WIKI_API = "https://pl.wikipedia.org/w/api.php"
GDELT1_EVENTS_BASE = "http://data.gdeltproject.org/events"

ALL_HISTORY_SOURCES: tuple[str, ...] = (
    "wiki-en",
    "wiki-pl",
    "sejm",
    "wiki-portal",
    "gdelt1",
    "relink",
)

# Unambiguous single-surname triggers ONLY for `country_code='PL'` historical events
# (deliberately excludes shared surnames like Kaczyński, Duda, Miller, Nowak, Kowalski).
_UNAMBIGUOUS_PL_LEADER_SURNAMES: dict[str, str] = {
    "tusk": "donald tusk",
    "morawieck": "mateusz morawiecki",
    "sikorsk": "radosław sikorski",
    "komorowsk": "bronisław komorowski",
    "kwasniewsk": "aleksander kwaśniewski",
    "kwaśniewsk": "aleksander kwaśniewski",
    "wales": "lech wałęsa",
    "wałęs": "lech wałęsa",
    "szydl": "beata szydło",
    "szydł": "beata szydło",
    "kopacz": "ewa kopacz",
    "trzaskowsk": "rafał trzaskowski",
    "nawrock": "karol nawrocki",
    "holowni": "szymon hołownia",
    "hołowni": "szymon hołownia",
    "ziobr": "zbigniew ziobro",
    "blaszczak": "mariusz błaszczak",
    "błaszczak": "mariusz błaszczak",
    "mentzen": "sławomir mentzen",
    "buzek": "jerzy buzek",
    "buzk": "jerzy buzek",
    "balcerowicz": "leszek balcerowicz",
    "cimoszewicz": "włodzimierz cimoszewicz",
    "marcinkiewicz": "kazimierz marcinkiewicz",
    "mazowieck": "tadeusz mazowiecki",
    "suchock": "hanna suchocka",
    "oleks": "józef oleksy",
    "schetyn": "grzegorz schetyna",
}

_PL_FIRST_SUFFIXES: tuple[str, ...] = ("ek", "er", "el", "eł", "a", "y", "i")
_PL_LAST_SUFFIXES: tuple[str, ...] = (
    "dzki",
    "cki",
    "ski",
    "dzka",
    "cka",
    "ska",
    "ek",
    "a",
    "o",
    "e",
    "y",
    "i",
)


_PL_FOLD_TABLE = str.maketrans(
    "ąćęłńóśźżĄĆĘŁŃÓŚŹŻ",
    "acelnoszzacelnoszz",
)


def _fold_polish_ascii(text: str) -> str:
    """Fold Polish diacritics to lowercase ASCII while keeping word boundaries intact."""
    return text.translate(_PL_FOLD_TABLE).lower()


def _pl_stem(token: str, suffixes: tuple[str, ...], min_stem: int) -> str:
    low = _fold_polish_ascii(token.strip())
    for suf in suffixes:
        if low.endswith(suf) and len(low) - len(suf) >= min_stem:
            return low[: -len(suf)]
    return low


def build_polish_inflected_name_pattern(
    full_name: str,
) -> tuple[str, re.Pattern[str]] | None:
    """Build a fast (prefilter_stem, compiled_regex) matching Polish grammatical inflections.

    Matches against `_fold_polish_ascii(text)`:
    - `"Donald Tusk"` matches `"Donald Tusk"`, `"Donalda Tuska"`, `"Donaldem Tuskiem"`;
    - `"Jarosław Kaczyński"` matches `"Jarosława Kaczyńskiego"`, `"Jarosławowi Kaczyńskiemu"`.
    """
    parts = [p for p in re.split(r"\s+", _fold_polish_ascii(full_name.strip())) if p]
    if len(parts) < 2:
        return None
    first_raw, last_raw = parts[0], parts[-1]
    if len(first_raw) < 3 or len(last_raw) < 4:
        return None
    first_stem = _pl_stem(first_raw, _PL_FIRST_SUFFIXES, min_stem=3)
    last_stem = _pl_stem(last_raw, _PL_LAST_SUFFIXES, min_stem=4)
    if len(first_stem) < 3 or len(last_stem) < 4:
        return None
    pat = re.compile(
        r"(?<!\w)"
        + re.escape(first_stem)
        + r"[a-z]{0,5}\s+"
        + re.escape(last_stem)
        + r"[a-z]{0,6}(?!\w)",
    )
    return last_stem[:4], pat


def _normalize_dsn(database_url: str) -> str:
    return (
        database_url.replace("cockroachdb+asyncpg://", "postgresql://")
        .replace("postgresql+asyncpg://", "postgresql://")
        .replace("cockroachdb://", "postgresql://")
    )


async def relink_polish_historical_events_sql(
    database_url: str,
    *,
    pl_people: dict[str, str],
) -> int:
    """Backfill missing `ATTENDED` links on Polish historical events using Polish declension stems."""
    if not pl_people:
        return 0
    dsn = _normalize_dsn(database_url)

    # Index inflected regexes by 4-char surname stem for sub-second matching over 10k+ events
    by_stem: dict[str, list[tuple[str, re.Pattern[str]]]] = {}
    for norm_name, pid in pl_people.items():
        built = build_polish_inflected_name_pattern(norm_name)
        if built is None:
            continue
        stem4, pat = built
        by_stem.setdefault(stem4, []).append((pid, pat))

    # Resolve unambiguous single-surname triggers to their real UUIDs in DB
    leader_patterns: list[tuple[str, str, re.Pattern[str]]] = []
    seen_leader_stems: set[tuple[str, str]] = set()
    for stem, canonical_norm in _UNAMBIGUOUS_PL_LEADER_SURNAMES.items():
        folded_stem = _fold_polish_ascii(stem)
        leader_pid = pl_people.get(normalize_entity_name(canonical_norm))
        if leader_pid and (folded_stem, leader_pid) not in seen_leader_stems:
            seen_leader_stems.add((folded_stem, leader_pid))
            leader_patterns.append(
                (
                    folded_stem,
                    leader_pid,
                    re.compile(
                        r"(?<!\w)" + re.escape(folded_stem) + r"[a-z]{0,6}(?!\w)",
                    ),
                )
            )

    conn = await asyncpg.connect(dsn, timeout=10.0, command_timeout=90.0)
    try:
        rows = await conn.fetch(
            """
            SELECT id, name, description, occurred_at, ended_at
            FROM entity
            WHERE type = 'event'
              AND parent_event_id IS NULL
              AND (
                  country_code = 'PL'
                  OR external_id LIKE 'whpl:%'
                  OR external_id LIKE 'gd1pl:%'
              )
              AND occurred_at IS NOT NULL
            """
        )
        if not rows:
            return 0

        existing_rows = await conn.fetch(
            """
            SELECT c.source_id, c.target_id
            FROM connection c
            JOIN entity e ON e.id = c.target_id
            WHERE c.source_type = 'person'
              AND c.target_type = 'event'
              AND c.label = 'ATTENDED'
              AND (
                  e.country_code = 'PL'
                  OR e.external_id LIKE 'whpl:%'
                  OR e.external_id LIKE 'gd1pl:%'
              )
            """
        )
        existing_pairs: set[tuple[str, str]] = {
            (str(r["source_id"]), str(r["target_id"])) for r in existing_rows
        }

        to_insert: list[
            tuple[
                uuid.UUID,
                uuid.UUID,
                uuid.UUID,
                str,
                str,
                datetime | None,
                str,
                str,
                datetime | None,
                datetime | None,
                str,
                float,
                float,
                float,
            ]
        ] = []
        seen_new: set[tuple[str, str]] = set()
        word_re = re.compile(r"[a-z]{4,}")

        for r in rows:
            ev_id = str(r["id"])
            text_blob = f"{r['name'] or ''} {r['description'] or ''}".strip()
            if not text_blob:
                continue
            low_blob = _fold_polish_ascii(text_blob)
            matched_pids: set[str] = set()

            # 1. Exact Polish inflected First+Last matching via 4-char stem prefilter
            seen_stems = {m.group(0)[:4] for m in word_re.finditer(low_blob)}
            for st4 in seen_stems:
                cands = by_stem.get(st4)
                if not cands:
                    continue
                for pid, pat in cands:
                    if pid not in matched_pids and pat.search(low_blob):
                        matched_pids.add(pid)

            # 2. Unambiguous single-surname triggers for Polish national leaders
            for stem, pid, lpat in leader_patterns:
                if (
                    pid not in matched_pids
                    and stem in low_blob
                    and lpat.search(low_blob)
                ):
                    matched_pids.add(pid)

            if not matched_pids:
                continue

            ev_dt: datetime | None = r["occurred_at"]
            end_dt: datetime | None = r["ended_at"]
            for pid in matched_pids:
                pair = (pid, ev_id)
                if pair in existing_pairs or pair in seen_new:
                    continue
                seen_new.add(pair)
                cid = connection_uuid(pid, ev_id, "ATTENDED", ev_dt, end_dt)
                to_insert.append(
                    (
                        uuid.UUID(cid),
                        uuid.UUID(pid),
                        uuid.UUID(ev_id),
                        "person",
                        "event",
                        ev_dt,
                        "ATTENDED",
                        "Mentioned in Polish historical record",
                        ev_dt,
                        end_dt,
                        "ingested",
                        0.5,
                        0.75,
                        0.0,
                    )
                )

        inserted = 0
        for off in range(0, len(to_insert), 400):
            batch = to_insert[off : off + 400]
            await conn.executemany(
                """
                INSERT INTO connection (
                    id, source_id, target_id, source_type, target_type,
                    effective_at, label, description, start_time, end_time,
                    origin, freshness, weight, smart_rank_score
                ) VALUES (
                    $1, $2, $3, $4, $5,
                    $6, $7, $8, $9, $10,
                    $11, $12, $13, $14
                )
                ON CONFLICT (id) DO NOTHING
                """,
                batch,
            )
            inserted += len(batch)
        return inserted
    finally:
        await conn.close()


_EN_MONTHS: dict[str, int] = {
    "january": 1,
    "february": 2,
    "march": 3,
    "april": 4,
    "may": 5,
    "june": 6,
    "july": 7,
    "august": 8,
    "september": 9,
    "october": 10,
    "november": 11,
    "december": 12,
}

_PL_MONTHS: dict[str, int] = {
    "styczeń": 1,
    "styczen": 1,
    "stycznia": 1,
    "luty": 2,
    "lutego": 2,
    "marzec": 3,
    "marca": 3,
    "kwiecień": 4,
    "kwiecien": 4,
    "kwietnia": 4,
    "maj": 5,
    "maja": 5,
    "czerwiec": 6,
    "czerwca": 6,
    "lipiec": 7,
    "lipca": 7,
    "sierpień": 8,
    "sierpien": 8,
    "sierpnia": 8,
    "wrzesień": 9,
    "wrzesien": 9,
    "września": 9,
    "wrzesnia": 9,
    "październik": 10,
    "pazdziernik": 10,
    "października": 10,
    "pazdziernika": 10,
    "listopad": 11,
    "listopada": 11,
    "grudzień": 12,
    "grudzien": 12,
    "grudnia": 12,
}

# Known Polish political/historical Wikipedia link aliases -> canonical English entity name
_PL_WIKI_ALIASES: dict[str, str] = {
    "sejm rzeczypospolitej polskiej": "Sejm of the Republic of Poland",
    "sejm rp": "Sejm of the Republic of Poland",
    "sejm": "Sejm of the Republic of Poland",
    "senat rzeczypospolitej polskiej": "Senate of Poland",
    "senat rp": "Senate of Poland",
    "prawo i sprawiedliwość": "Law and Justice",
    "platforma obywatelska": "Civic Platform",
    "koalicja obywatelska": "Civic Coalition",
    "polskie stronnictwo ludowe": "Polish People's Party",
    "sojusz lewicy demokratycznej": "Democratic Left Alliance",
    "nowa lewica": "New Left",
    "konfederacja wolność i niepodległość": "Confederation Liberty and Independence",
    "polska 2050": "Poland 2050",
    "warszawa": "Warsaw",
    "kraków": "Kraków",
    "gdańsk": "Gdańsk",
    "wrocław": "Wrocław",
    "poznań": "Poznań",
    "łódź": "Łódź",
    "szczecin": "Szczecin",
    "katowice": "Katowice",
    "lublin": "Lublin",
    "białystok": "Białystok",
    "unia europejska": "European Union",
    "komisja europejska": "European Commission",
    "trybunał konstytucyjny": "Constitutional Tribunal",
    "sąd najwyższy": "Supreme Court of Poland",
    "narodowy bank polski": "National Bank of Poland",
    "rada ministrów": "Council of Ministers of Poland",
}

_SECTION_H2_RE = re.compile(r"^==\s*([^=]+?)\s*==\s*$")
_SECTION_H3_RE = re.compile(r"^===\s*([^=]+?)\s*===\s*$")
_REF_TAG_RE = re.compile(r"<ref[^>]*>(.*?)</ref>", re.DOTALL | re.IGNORECASE)
_SELF_CLOSING_REF_RE = re.compile(r"<ref[^>]*/>", re.IGNORECASE)
_HTML_COMMENT_RE = re.compile(r"<!--.*?-->", re.DOTALL)
_WIKILINK_RE = re.compile(r"\[\[([^|\]]+?)(?:\|([^\]]+?))?\]\]")
_EXTLINK_RE = re.compile(r"\[(https?://[^\s\]]+)(?:\s+([^\]]+))?\]")
_CITE_PARAM_RE = re.compile(
    r"\|\s*([a-zA-Z0-9_\sąćęłńóśźżĄĆĘŁŃÓŚŹŻ-]+?)\s*=\s*([^|}\n]+)"
)
_TEMPLATE_RE = re.compile(r"\{\{[^{}]*\}\}")
_BOLD_ITALIC_RE = re.compile(r"'{2,5}")
_WS_RE = re.compile(r"\s+")

_EN_DAY_MONTH_RE = re.compile(
    r"^(?:\[\[)?(\d{1,2})\s+(" + "|".join(_EN_MONTHS.keys()) + r")(?:\]\])?"
    r"(?:\s*[–—\-]\s*(?:\[\[)?(?:\d{1,2}\s+)?(?:[A-Za-z]+\s*)?(?:\]\])?)?"
    r"(?:\s*[:–—\-]\s*|\s*$)",
    re.IGNORECASE,
)
_EN_MONTH_DAY_RE = re.compile(
    r"^(?:\[\[)?(" + "|".join(_EN_MONTHS.keys()) + r")\s+(\d{1,2})(?:\]\])?"
    r"(?:\s*[–—\-]\s*(?:\[\[)?(?:[A-Za-z]+\s+)?\d{1,2}(?:\]\])?)?"
    r"(?:\s*[:–—\-]\s*|\s*$)",
    re.IGNORECASE,
)
_PL_DAY_MONTH_RE = re.compile(
    r"^(?:\[\[)?(\d{1,2})\s+("
    + "|".join(_PL_MONTHS.keys())
    + r")(?:[^\]\n]*)?(?:\]\])?"
    r"(?:\s*[–—\-]\s*(?:\[\[)?\d{1,2}(?:\s+[a-ząćęłńóśźż]+)?(?:\]\])?)?"
    r"(?:\s*[:–—\-]\s*|\s*$)",
    re.IGNORECASE,
)
_PL_DAY_RANGE_PIPE_RE = re.compile(
    r"^\[\[(\d{1,2})\s+(" + "|".join(_PL_MONTHS.keys()) + r")\|[^\]]+\]\]"
    r"\s*[–—\-]\s*\[\[(\d{1,2})\s+("
    + "|".join(_PL_MONTHS.keys())
    + r")(?:\|[^\]]+)?\]\]"
    r"(?:\s*[:–—\-]\s*|\s*$)",
    re.IGNORECASE,
)
_WAYBACK_PREFIX_RE = re.compile(
    r"^https?://web\.archive\.org/web/\d+(?:[a-z_]+)?/(https?://.+)$",
    re.IGNORECASE,
)
_SLUG_STOPWORDS: frozenset[str] = frozenset(
    {
        "html",
        "htm",
        "php",
        "asp",
        "aspx",
        "news",
        "world",
        "europe",
        "poland",
        "article",
        "articles",
        "story",
        "index",
        "wiadomosci",
        "kraj",
        "polska",
        "polityka",
        "swiat",
        "amp",
    }
)


@dataclass(frozen=True)
class HistoricalCitation:
    url: str
    title: str | None = None
    publisher: str | None = None
    published_at: datetime | None = None


@dataclass(frozen=True)
class HistoricalWikiEvent:
    event_date: date
    end_date: date | None
    headline: str
    language: str
    wiki_page: str
    wiki_titles: tuple[str, ...] = ()
    citations: tuple[HistoricalCitation, ...] = ()


@dataclass(frozen=True)
class PolandHistoryStats:
    start_year: int
    end_year: int
    sources_run: list[str] = field(default_factory=list)
    wiki_en_events: int = 0
    wiki_pl_events: int = 0
    wiki_portal_events: int = 0
    sejm_terms_loaded: int = 0
    sejm_mps_loaded: int = 0
    gdelt1_days_processed: int = 0
    gdelt1_events_loaded: int = 0
    total_entities_loaded: int = 0
    total_connections_loaded: int = 0
    total_sources_loaded: int = 0
    parquet_slices_written: int = 0
    duration_ms: float = 0.0


def _unwrap_wayback_url(url: str) -> str:
    m = _WAYBACK_PREFIX_RE.match(url.strip())
    return m.group(1) if m else url.strip()


def _parse_citation_date(raw: str | None) -> datetime | None:
    if not raw:
        return None
    val = raw.strip()
    m = re.search(r"(\d{4})-(\d{1,2})-(\d{1,2})", val)
    if m:
        try:
            return datetime(int(m.group(1)), int(m.group(2)), int(m.group(3)))
        except ValueError:
            return None
    return None


def _extract_citations_from_wikitext(raw_line: str) -> list[HistoricalCitation]:
    """Extract real historical press URLs/titles/publishers from `<ref>{{cite ...}}</ref>` & `[url label]`."""
    citations: list[HistoricalCitation] = []
    seen_urls: set[str] = set()

    for m_ref in _REF_TAG_RE.finditer(raw_line):
        ref_body = m_ref.group(1).strip()
        params: dict[str, str] = {}
        for pm in _CITE_PARAM_RE.finditer(ref_body):
            key = pm.group(1).strip().lower()
            val = pm.group(2).strip()
            if key and val:
                params[key] = val

        url_raw = (
            params.get("url") or params.get("archive-url") or params.get("archiwum")
        )
        if url_raw and url_raw.startswith(("http://", "https://")):
            clean_url = _unwrap_wayback_url(url_raw.rstrip(").,;"))
            if clean_url not in seen_urls:
                seen_urls.add(clean_url)
                title = (
                    params.get("title")
                    or params.get("tytuł")
                    or params.get("tytul")
                    or None
                )
                publisher = (
                    params.get("work")
                    or params.get("newspaper")
                    or params.get("website")
                    or params.get("publisher")
                    or params.get("opublikowany")
                    or params.get("czasopismo")
                    or None
                )
                pub_dt = _parse_citation_date(params.get("date") or params.get("data"))
                citations.append(
                    HistoricalCitation(
                        url=clean_url,
                        title=clean_display_text(title, max_len=200) if title else None,
                        publisher=clean_display_text(publisher, max_len=80)
                        if publisher
                        else None,
                        published_at=pub_dt,
                    )
                )
            continue

        for em in _EXTLINK_RE.finditer(ref_body):
            clean_url = _unwrap_wayback_url(em.group(1).rstrip(").,;"))
            if (
                clean_url.startswith(("http://", "https://"))
                and clean_url not in seen_urls
            ):
                seen_urls.add(clean_url)
                lbl = _BOLD_ITALIC_RE.sub("", (em.group(2) or "")).strip("() ")
                citations.append(
                    HistoricalCitation(
                        url=clean_url,
                        title=clean_display_text(lbl, max_len=200) if lbl else None,
                    )
                )

    return citations


def _clean_chronology_text(raw: str) -> str:
    txt = _HTML_COMMENT_RE.sub("", raw)
    txt = _REF_TAG_RE.sub("", txt)
    txt = _SELF_CLOSING_REF_RE.sub("", txt)
    for _ in range(4):
        new_txt = _TEMPLATE_RE.sub("", txt)
        if new_txt == txt:
            break
        txt = new_txt

    def _repl_link(m: re.Match[str]) -> str:
        target = m.group(1).strip()
        label = (m.group(2) or target).strip()
        if target.lower().startswith(
            ("file:", "image:", "plik:", "grafika:", "category:", "kategoria:")
        ):
            return ""
        return label

    txt = _WIKILINK_RE.sub(_repl_link, txt)
    txt = _EXTLINK_RE.sub("", txt)
    txt = _BOLD_ITALIC_RE.sub("", txt)
    txt = re.sub(r"<[^>]+>", "", txt)
    txt = _WS_RE.sub(" ", txt).strip(" -–—:;.,")
    return clean_display_text(txt)


def _extract_wikilinks(raw: str) -> list[str]:
    without_refs = _REF_TAG_RE.sub("", raw)
    titles: list[str] = []
    for m in _WIKILINK_RE.finditer(without_refs):
        t = m.group(1).split("#", 1)[0].strip()
        low = t.lower()
        if not t or low.startswith(
            (
                "file:",
                "image:",
                "plik:",
                "grafika:",
                "category:",
                "kategoria:",
                "portal:",
            )
        ):
            continue
        # Skip pure calendar day/year links like "15 October" or "1 stycznia" or "2015"
        if re.fullmatch(r"\d{4}", t):
            continue
        if (
            _EN_DAY_MONTH_RE.fullmatch(t)
            or _EN_MONTH_DAY_RE.fullmatch(t)
            or _PL_DAY_MONTH_RE.fullmatch(t)
        ):
            continue
        if t not in titles:
            titles.append(t)
    return titles


def parse_year_chronology_wikitext(
    year: int,
    wikitext: str,
    *,
    language: str,
    wiki_page: str,
) -> list[HistoricalWikiEvent]:
    """Parse month-by-month dated Polish events from EN `YYYY_in_Poland` or PL `YYYY` wikitext."""
    if not wikitext:
        return []

    is_pl = language == "pl"
    in_events = False
    current_month: int | None = None
    current_date: date | None = None
    current_end_date: date | None = None
    events: list[HistoricalWikiEvent] = []

    for raw_line in wikitext.splitlines():
        line = raw_line.strip()
        if not line:
            continue

        m2 = _SECTION_H2_RE.match(line)
        if m2:
            heading = m2.group(1).strip().lower()
            if is_pl:
                in_events = "wydarzenia w polsce" in heading
            else:
                in_events = heading == "events" or heading.startswith("events ")
            current_month = None
            current_date = None
            current_end_date = None
            continue

        if not in_events:
            continue

        m3 = _SECTION_H3_RE.match(line)
        if m3:
            sub = m3.group(1).strip().lower()
            month_map = _PL_MONTHS if is_pl else _EN_MONTHS
            current_month = month_map.get(sub)
            current_date = None
            current_end_date = None
            continue

        if not line.startswith("*"):
            continue

        depth = len(line) - len(line.lstrip("*"))
        body = line[depth:].strip()
        if not body:
            continue

        ev_date: date | None = None
        ev_end: date | None = None
        rest = body

        if is_pl:
            mr = _PL_DAY_RANGE_PIPE_RE.match(body)
            if mr:
                try:
                    ev_date = date(
                        year, _PL_MONTHS[mr.group(2).lower()], int(mr.group(1))
                    )
                    ev_end = date(
                        year, _PL_MONTHS[mr.group(4).lower()], int(mr.group(3))
                    )
                except ValueError:
                    ev_date = None
                rest = body[mr.end() :].strip()
            else:
                mp = _PL_DAY_MONTH_RE.match(body)
                if mp:
                    try:
                        ev_date = date(
                            year, _PL_MONTHS[mp.group(2).lower()], int(mp.group(1))
                        )
                    except ValueError:
                        ev_date = None
                    rest = body[mp.end() :].strip()
        else:
            me1 = _EN_DAY_MONTH_RE.match(body)
            me2 = _EN_MONTH_DAY_RE.match(body) if not me1 else None
            if me1:
                try:
                    ev_date = date(
                        year, _EN_MONTHS[me1.group(2).lower()], int(me1.group(1))
                    )
                except ValueError:
                    ev_date = None
                rest = body[me1.end() :].strip()
            elif me2:
                try:
                    ev_date = date(
                        year, _EN_MONTHS[me2.group(1).lower()], int(me2.group(2))
                    )
                except ValueError:
                    ev_date = None
                rest = body[me2.end() :].strip()

        if ev_date is not None:
            current_date = ev_date
            current_end_date = ev_end
            if not rest:
                # Date-only grouping bullet (`* 1 January`), children `** ...` follow
                continue
        else:
            if depth >= 2 and current_date is not None:
                ev_date = current_date
                ev_end = current_end_date
            elif current_month is not None:
                ev_date = date(year, current_month, 1)
            else:
                continue

        cleaned = _clean_chronology_text(rest)
        if len(cleaned) < 22:
            continue

        headline = cleaned if len(cleaned) <= 210 else cleaned[:207].rstrip() + "..."
        citations = _extract_citations_from_wikitext(rest)
        wiki_titles = _extract_wikilinks(rest)
        events.append(
            HistoricalWikiEvent(
                event_date=ev_date,
                end_date=ev_end,
                headline=headline,
                language=language,
                wiki_page=wiki_page,
                wiki_titles=tuple(wiki_titles),
                citations=tuple(citations),
            )
        )

    return events


def transform_historical_wiki_events(
    events: list[HistoricalWikiEvent],
    *,
    known_by_name: dict[tuple[str, str], str],
    fetched_at: datetime | None = None,
) -> TransformedDataset:
    """Convert parsed EN/PL Wikipedia Poland chronology events + press citations to Parquet tables."""
    now = fetched_at or datetime.now(UTC)
    now_naive = now.replace(tzinfo=None)
    ingest_date = now.date()

    entity_records: list[dict[str, Any]] = []
    connection_records: list[dict[str, Any]] = []
    source_records: list[dict[str, Any]] = []
    catalog_records: list[dict[str, Any]] = []
    pub_engine = PublicationEngine(fetched_at=now)
    seen_event_ids: set[str] = set()

    # Lookup map normalizing known entity names + PL canonical aliases
    for ev in events:
        day_str = ev.event_date.isoformat()
        ev_dt = datetime(ev.event_date.year, ev.event_date.month, ev.event_date.day)
        end_dt = (
            datetime(ev.end_date.year, ev.end_date.month, ev.end_date.day)
            if ev.end_date is not None and ev.end_date >= ev.event_date
            else None
        )
        ev_key = f"{ev.language}:{day_str}:{normalize_entity_name(ev.headline)[:90]}"
        ev_id = entity_uuid("wiki_pl_history", ev_key)
        if ev_id in seen_event_ids:
            continue
        seen_event_ids.add(ev_id)

        wiki_host = "pl.wikipedia.org" if ev.language == "pl" else "en.wikipedia.org"
        wiki_url = f"https://{wiki_host}/wiki/{quote(ev.wiki_page, safe=':/_')}"

        entity_records.append(
            {
                "id": ev_id,
                "entity_type": "event",
                "external_id": f"whpl:{ev.language}:{ev_id[:12]}",
                "name": ev.headline,
                "description": (
                    f"Historical event in Poland ({day_str}) documented on "
                    f"{'Polish' if ev.language == 'pl' else 'English'} Wikipedia."
                ),
                "url": None,
                "publisher": None,
                "country_code": "PL",
                "country_name": "Poland",
                "region": None,
                "city": None,
                "latitude": None,
                "longitude": None,
                "place_kind": None,
                "occurred_at": ev_dt,
                "ended_at": end_dt,
                "published_at": None,
                "source_updated_at": None,
                "ingested_at": now_naive,
                "updated_at": now,
                "ingest_date": ingest_date,
            }
        )
        source_records.append(
            {
                "id": source_uuid("event", ev_id, "wikipedia", wiki_url),
                "target_type": "event",
                "target_id": ev_id,
                "source_name": "wikipedia",
                "external_id": f"{ev.language}:{ev.wiki_page}",
                "url": wiki_url,
                "title": f"Wikipedia: {ev.wiki_page} ({day_str})",
                "revision_id": None,
                "published_at": ev_dt,
                "source_updated_at": None,
                "fetched_at": now,
                "ingest_date": ingest_date,
            }
        )
        catalog_records.append(
            {
                "source_name": f"wiki_history_{ev.language}",
                "external_id": f"whpl:{ev.language}:{ev_id[:12]}",
                "entity_id": ev_id,
                "entity_type": "event",
                "revision_id": day_str,
                "upstream_modified": day_str,
                "content_hash": content_hash({"id": ev_id, "name": ev.headline}),
                "last_fetched_at": now,
                "status": "active",
            }
        )

        # Link to known catalog people, organizations, and places
        linked_targets: set[tuple[str, str, str]] = set()
        for raw_title in ev.wiki_titles:
            aliased = _PL_WIKI_ALIASES.get(raw_title.lower(), raw_title)
            candidates = (
                normalize_entity_name(aliased),
                normalize_entity_name(raw_title),
            )
            matched_person: str | None = None
            matched_place: str | None = None
            for norm in candidates:
                if not norm:
                    continue
                if matched_person is None:
                    matched_person = known_by_name.get(("person", norm))
                if matched_place is None:
                    matched_place = known_by_name.get(("place", norm))

            if matched_person is not None:
                edge_key = (matched_person, ev_id, "ATTENDED")
                if edge_key not in linked_targets:
                    linked_targets.add(edge_key)
                    cid = connection_uuid(
                        matched_person, ev_id, "ATTENDED", ev_dt, end_dt
                    )
                    connection_records.append(
                        {
                            "id": cid,
                            "source_id": matched_person,
                            "target_id": ev_id,
                            "label": "ATTENDED",
                            "description": f"Linked in {ev.wiki_page} ({day_str})",
                            "start_time": ev_dt,
                            "end_time": end_dt,
                            "updated_at": now,
                            "ingest_date": ingest_date,
                        }
                    )
                    source_records.append(
                        {
                            "id": source_uuid("connection", cid, "wikipedia", wiki_url),
                            "target_type": "connection",
                            "target_id": cid,
                            "source_name": "wikipedia",
                            "external_id": f"{ev.language}:{ev.wiki_page}",
                            "url": wiki_url,
                            "title": f"Wikipedia: {ev.wiki_page}",
                            "revision_id": None,
                            "published_at": ev_dt,
                            "source_updated_at": None,
                            "fetched_at": now,
                            "ingest_date": ingest_date,
                        }
                    )
            elif matched_place is not None:
                edge_key = (ev_id, matched_place, "LOCATED_IN")
                if edge_key not in linked_targets:
                    linked_targets.add(edge_key)
                    cid = connection_uuid(
                        ev_id, matched_place, "LOCATED_IN", ev_dt, end_dt
                    )
                    connection_records.append(
                        {
                            "id": cid,
                            "source_id": ev_id,
                            "target_id": matched_place,
                            "label": "LOCATED_IN",
                            "description": f"Location referenced in {ev.wiki_page}",
                            "start_time": ev_dt,
                            "end_time": end_dt,
                            "updated_at": now,
                            "ingest_date": ingest_date,
                        }
                    )

        # Promote inline historical press citations into first-class Publication entities
        for cit in ev.citations:
            pub_id = pub_engine.register_publication(
                url=cit.url,
                title=cit.title or ev.headline,
                publisher=cit.publisher,
                published_at=cit.published_at or ev_dt,
                source_name="wiki_citation",
                country_code="PL",
                country_name="Poland",
            )
            if pub_id is not None:
                pub_engine.link_mention(
                    publication_id=pub_id,
                    target_id=ev_id,
                    target_type="event",
                    description="Cited historical press report",
                    source_url=cit.url,
                    source_name="wiki_citation",
                    published_at=cit.published_at or ev_dt,
                )

    entity_records.extend(pub_engine.entity_records)
    connection_records.extend(pub_engine.connection_records)
    source_records.extend(pub_engine.source_records)
    catalog_records.extend(pub_engine.catalog_records)

    entities_df = (
        pl.DataFrame(entity_records, schema=ENTITY_SCHEMA).unique(subset=["id"])
        if entity_records
        else empty_frame(ENTITY_SCHEMA)
    )
    connections_df = (
        pl.DataFrame(connection_records, schema=CONNECTION_SCHEMA).unique(subset=["id"])
        if connection_records
        else empty_frame(CONNECTION_SCHEMA)
    )
    sources_df = (
        pl.DataFrame(source_records, schema=SOURCE_SCHEMA).unique(subset=["id"])
        if source_records
        else empty_frame(SOURCE_SCHEMA)
    )
    catalog_df = (
        pl.DataFrame(catalog_records, schema=CATALOG_SCHEMA).unique(
            subset=["source_name", "external_id"]
        )
        if catalog_records
        else empty_frame(CATALOG_SCHEMA)
    )
    return TransformedDataset(
        entities=entities_df,
        connections=connections_df,
        sources=sources_df,
        catalog=catalog_df,
    )


def _headline_from_url_slug(url: str) -> str | None:
    """Derive a clean readable title from a historical press URL slug (GDELT 1.0)."""
    try:
        path = unquote(urlparse(url).path or "")
    except ValueError:
        return None
    segments = [s for s in path.split("/") if s and not s.isdigit()]
    if not segments:
        return None
    best = max(segments, key=len)
    best = re.sub(r"\.[a-z0-9]{2,5}$", "", best, flags=re.IGNORECASE)
    best = re.sub(r"[,_]+[0-9a-f]{4,}$", "", best, flags=re.IGNORECASE)
    words = [w for w in re.split(r"[-_+.]+", best) if w and not w.isdigit()]
    words = [w for w in words if w.lower() not in _SLUG_STOPWORDS]
    if len(words) < 3:
        return None
    phrase = " ".join(words[:18])
    return clean_display_text(phrase[:1].upper() + phrase[1:], max_len=190)


def parse_gdelt1_poland_tsv(
    tsv_text: str,
    *,
    known_people_by_norm: dict[str, str],
    min_mentions: int = 8,
    max_events_per_day: int = 60,
    fetched_at: datetime | None = None,
) -> TransformedDataset:
    """Parse one GDELT 1.0 daily `.export.CSV` TSV strictly for high-signal Poland press events."""
    now = fetched_at or datetime.now(UTC)
    now_naive = now.replace(tzinfo=None)
    ingest_date = now.date()

    # Precompute 2-token surname/full-name lookup for linking URL headlines to known Polish people
    people_phrases: list[tuple[str, str]] = [
        (norm_name, pid)
        for norm_name, pid in known_people_by_norm.items()
        if " " in norm_name and len(norm_name) >= 7
    ]

    candidates: list[tuple[int, date, str, str, str, str]] = []
    seen_urls: set[str] = set()
    reader = csv.reader(io.StringIO(tsv_text), delimiter="\t")
    for row in reader:
        if len(row) < 58:
            continue
        url = row[57].strip()
        if not url.startswith(("http://", "https://")) or url in seen_urls:
            continue
        act1_cc = row[7].strip().upper()
        act2_cc = row[17].strip().upper()
        geo_cc = row[51].strip().upper()
        if geo_cc != "PL" and act1_cc != "POL" and act2_cc != "POL":
            continue
        try:
            mentions = int(row[31] or "0")
        except ValueError:
            mentions = 0
        if mentions < min_mentions:
            continue
        sqldate = row[1].strip()
        if len(sqldate) != 8 or not sqldate.isdigit():
            continue
        try:
            ev_date = date(int(sqldate[:4]), int(sqldate[4:6]), int(sqldate[6:8]))
        except ValueError:
            continue
        event_code = row[26].strip()
        actor1 = row[6].strip()
        actor2 = row[16].strip()
        slug_title = _headline_from_url_slug(url)
        if not slug_title:
            action = (
                "Political statement"
                if event_code.startswith(("01", "02", "03", "04"))
                else "Political development"
            )
            actors = " and ".join(a for a in (actor1, actor2) if a)[:80]
            if not actors:
                continue
            slug_title = f"{action}: {actors} (Poland)"
        seen_urls.add(url)
        candidates.append((mentions, ev_date, url, slug_title, actor1, actor2))

    candidates.sort(key=lambda item: item[0], reverse=True)
    selected = candidates[:max_events_per_day]

    entity_records: list[dict[str, Any]] = []
    connection_records: list[dict[str, Any]] = []
    source_records: list[dict[str, Any]] = []
    catalog_records: list[dict[str, Any]] = []
    pub_engine = PublicationEngine(fetched_at=now)

    for mentions, ev_date, url, headline, actor1, actor2 in selected:
        day_str = ev_date.isoformat()
        ev_dt = datetime(ev_date.year, ev_date.month, ev_date.day)
        ev_id = entity_uuid("gdelt1_pl", f"{day_str}:{url}")
        entity_records.append(
            {
                "id": ev_id,
                "entity_type": "event",
                "external_id": f"gd1pl:{ev_id[:12]}",
                "name": headline,
                "description": (
                    f"Historical Polish press event ({day_str}, {mentions} GDELT mentions)."
                ),
                "url": None,
                "publisher": None,
                "country_code": "PL",
                "country_name": "Poland",
                "region": None,
                "city": None,
                "latitude": None,
                "longitude": None,
                "place_kind": None,
                "occurred_at": ev_dt,
                "ended_at": None,
                "published_at": None,
                "source_updated_at": None,
                "ingested_at": now_naive,
                "updated_at": now,
                "ingest_date": ingest_date,
            }
        )
        pub_id = pub_engine.register_publication(
            url=url,
            title=headline,
            published_at=ev_dt,
            source_name="gdelt1_news",
            country_code="PL",
            country_name="Poland",
        )
        if pub_id is not None:
            pub_engine.link_mention(
                publication_id=pub_id,
                target_id=ev_id,
                target_type="event",
                description="Historical GDELT press report",
                source_url=url,
                source_name="gdelt1_news",
                published_at=ev_dt,
            )

        # Match known Polish people mentioned in the article headline or actor fields
        haystack = f" {normalize_entity_name(headline)} {normalize_entity_name(actor1)} {normalize_entity_name(actor2)} "
        matched_pids: list[str] = []
        for norm_name, pid in people_phrases:
            if f" {norm_name} " in haystack:
                matched_pids.append(pid)
                if len(matched_pids) >= 5:
                    break
        for pid in matched_pids:
            cid = connection_uuid(pid, ev_id, "ATTENDED", ev_dt, None)
            connection_records.append(
                {
                    "id": cid,
                    "source_id": pid,
                    "target_id": ev_id,
                    "label": "ATTENDED",
                    "description": f"Historical press report ({day_str})",
                    "start_time": ev_dt,
                    "end_time": None,
                    "updated_at": now,
                    "ingest_date": ingest_date,
                }
            )
            source_records.append(
                {
                    "id": source_uuid("connection", cid, "gdelt1_news", url),
                    "target_type": "connection",
                    "target_id": cid,
                    "source_name": "gdelt1_news",
                    "external_id": f"gd1:{day_str}",
                    "url": url,
                    "title": headline[:200],
                    "revision_id": None,
                    "published_at": ev_dt,
                    "source_updated_at": None,
                    "fetched_at": now,
                    "ingest_date": ingest_date,
                }
            )

    entity_records.extend(pub_engine.entity_records)
    connection_records.extend(pub_engine.connection_records)
    source_records.extend(pub_engine.source_records)
    catalog_records.extend(pub_engine.catalog_records)

    return TransformedDataset(
        entities=pl.DataFrame(entity_records, schema=ENTITY_SCHEMA).unique(
            subset=["id"]
        )
        if entity_records
        else empty_frame(ENTITY_SCHEMA),
        connections=pl.DataFrame(connection_records, schema=CONNECTION_SCHEMA).unique(
            subset=["id"]
        )
        if connection_records
        else empty_frame(CONNECTION_SCHEMA),
        sources=pl.DataFrame(source_records, schema=SOURCE_SCHEMA).unique(subset=["id"])
        if source_records
        else empty_frame(SOURCE_SCHEMA),
        catalog=pl.DataFrame(catalog_records, schema=CATALOG_SCHEMA).unique(
            subset=["source_name", "external_id"]
        )
        if catalog_records
        else empty_frame(CATALOG_SCHEMA),
    )


async def _load_db_known_entities(
    database_url: str,
) -> tuple[dict[tuple[str, str], str], dict[str, str]]:
    """Load existing `(entity_type, norm_name) -> uuid` and Polish person lookup from CockroachDB."""
    dsn = _normalize_dsn(database_url)
    known: dict[tuple[str, str], str] = {}
    pl_people: dict[str, str] = {}
    conn = await asyncpg.connect(dsn, timeout=10.0, command_timeout=90.0)
    try:
        rows = await conn.fetch(
            """
            SELECT id, type, name, country_code
            FROM entity
            WHERE type IN ('person', 'organization', 'place')
            """
        )
        for r in rows:
            etype = str(r["type"])
            norm = normalize_entity_name(str(r["name"] or ""))
            if not norm:
                continue
            eid = str(r["id"])
            known.setdefault((etype, norm), eid)
            if etype == "person" and (r["country_code"] or "").upper() == "PL":
                pl_people.setdefault(norm, eid)
    finally:
        await conn.close()
    return known, pl_people


async def _fetch_wiki_pages_batch(
    client: httpx.AsyncClient,
    api_url: str,
    titles: list[str],
    retry_policy: RetryPolicy,
) -> dict[str, str]:
    """Fetch raw wikitext for up to 20 pages per call with automatic retry."""
    out: dict[str, str] = {}
    for off in range(0, len(titles), 20):
        batch = titles[off : off + 20]

        async def _get(b: list[str] = batch) -> dict[str, Any]:
            resp = await client.get(
                api_url,
                params={
                    "action": "query",
                    "titles": "|".join(b),
                    "prop": "revisions",
                    "rvprop": "content",
                    "rvslots": "main",
                    "format": "json",
                    "formatversion": "2",
                },
            )
            resp.raise_for_status()
            payload = resp.json()
            return payload if isinstance(payload, dict) else {}

        try:
            data = await retry_async(
                _get,
                policy=retry_policy,
                retry_on=(httpx.HTTPError, httpx.TimeoutException),
            )
        except (httpx.HTTPError, httpx.TimeoutException) as exc:
            _logger.warning(
                "Wikipedia batch fetch failed (%s, batch=%s): %s",
                api_url,
                batch[:3],
                exc,
            )
            continue

        for page in data.get("query", {}).get("pages", []):
            if not isinstance(page, dict) or page.get("missing"):
                continue
            title = str(page.get("title") or "").strip()
            revs = page.get("revisions") or []
            if not title or not revs:
                continue
            content = str(revs[0].get("slots", {}).get("main", {}).get("content") or "")
            if content:
                out[title.replace(" ", "_")] = content
                out[title] = content
        await asyncio.sleep(0.25)
    return out


def _write_history_parquet(
    dataset: TransformedDataset,
    history_dir: Path,
    *,
    source_tag: str,
    slice_tag: str,
) -> int:
    """Persist one historical slice to partitioned Parquet for disk reproducibility."""
    if dataset.entities.height == 0 and dataset.connections.height == 0:
        return 0
    slice_dir = history_dir / source_tag / slice_tag
    slice_dir.mkdir(parents=True, exist_ok=True)
    if dataset.entities.height > 0:
        dataset.entities.write_parquet(slice_dir / "entities.parquet")
    if dataset.connections.height > 0:
        dataset.connections.write_parquet(slice_dir / "connections.parquet")
    if dataset.sources.height > 0:
        dataset.sources.write_parquet(slice_dir / "sources.parquet")
    return 1


async def run_poland_history_backfill(
    *,
    start_year: int = 2006,
    end_year: int = 2026,
    data_dir: Path,
    database_url: str | None = None,
    sources: list[str] | None = None,
    gdelt_step_days: int = 7,
    gdelt_min_mentions: int = 8,
    gdelt_max_events_per_day: int = 50,
    sejm_enrich_wikipedia: bool = False,
    target_db: bool = True,
    target_parquet: bool = True,
) -> PolandHistoryStats:
    """Execute the multi-source 20–30 year Polish historical timeline & press backfill."""
    t0 = time.perf_counter()
    active_sources = [s.strip().lower() for s in (sources or list(ALL_HISTORY_SOURCES))]
    run_id = str(uuid.uuid4())
    history_dir = data_dir / "poland_history"
    if target_parquet:
        history_dir.mkdir(parents=True, exist_ok=True)

    fetch_cfg = FetchConfig(
        user_agent="CaatchPolandHistory/0.1 (https://github.com/caatch; contact@caatch.app)",
        timeout_seconds=30.0,
        enrich_wikipedia=sejm_enrich_wikipedia,
    )
    retry_policy = RetryPolicy(
        max_attempts=4, base_delay_seconds=1.0, max_delay_seconds=15.0
    )

    known_by_name: dict[tuple[str, str], str] = {}
    pl_people: dict[str, str] = {}
    if target_db and database_url:
        known_by_name, pl_people = await _load_db_known_entities(database_url)
        _logger.info(
            "Loaded existing DB catalog for Poland history linking (%d entities, %d Polish people)",
            len(known_by_name),
            len(pl_people),
        )

    wiki_en_events = 0
    wiki_pl_events = 0
    wiki_portal_events = 0
    sejm_terms_loaded = 0
    sejm_mps_loaded = 0
    gdelt1_days_processed = 0
    gdelt1_events_loaded = 0
    total_ents = 0
    total_conns = 0
    total_srcs = 0
    parquet_slices = 0

    async def _persist_slice(
        ds: TransformedDataset, source_tag: str, slice_tag: str
    ) -> None:
        nonlocal total_ents, total_conns, total_srcs, parquet_slices
        if ds.entities.height == 0 and ds.connections.height == 0:
            return
        # Update in-memory catalog immediately so later sources link to newly ingested Polish MPs!
        if ds.entities.height > 0:
            for row in ds.entities.select(
                ["id", "entity_type", "name", "country_code"]
            ).iter_rows():
                eid, etype, ename, ecc = row
                norm = normalize_entity_name(str(ename or ""))
                if norm and etype in ("person", "organization", "place"):
                    known_by_name.setdefault((str(etype), norm), str(eid))
                    if etype == "person" and str(ecc or "").upper() == "PL":
                        pl_people.setdefault(norm, str(eid))
        if target_parquet:
            parquet_slices += _write_history_parquet(
                ds, history_dir, source_tag=source_tag, slice_tag=slice_tag
            )
        if target_db and database_url:
            lstats = await _load_postgres_or_cockroach(
                ds.entities,
                ds.connections,
                ds.sources,
                database_url,
                batch_size=300,
                clear=False,
            )
            total_ents += lstats.entities_loaded
            total_conns += lstats.connections_loaded
            total_srcs += lstats.sources_loaded
        else:
            total_ents += ds.entities.height
            total_conns += ds.connections.height
            total_srcs += ds.sources.height

    with pipeline_log_context("poland_history", run_id=run_id):
        _logger.info(
            "Starting poland_history backfill (%d..%d, sources=%s, target_db=%s, target_parquet=%s)",
            start_year,
            end_year,
            active_sources,
            target_db,
            target_parquet,
        )

        # ── 1. Multi-Term Sejm RP Official Open Data API FIRST (seeds ALL 20-30y Polish MPs!) ──
        if "sejm" in active_sources:
            t_st = time.perf_counter()
            with pipeline_log_context("poland_history", stage="sejm_multi_term"):
                terms = [
                    t
                    for t, (t_start, t_end) in sorted(SEJM_TERM_DATES.items())
                    if t_start.year <= end_year
                    and (t_end is None or t_end.year >= start_year)
                ]
                _logger.info("Fetching Sejm RP official data for terms %s", terms)
                async with SejmClient(fetch_cfg, retry_policy=retry_policy) as sejm:
                    for term in terms:
                        try:
                            sres = await sejm.fetch_dataset(
                                SejmSourceConfig(
                                    enabled=True, term=term, max_proceedings=40
                                ),
                                known_by_name=known_by_name,
                            )
                            await _persist_slice(
                                sres.dataset, "sejm", f"term_{term:02d}"
                            )
                            sejm_terms_loaded += 1
                            sejm_mps_loaded += sres.mps_count
                            _logger.info(
                                "Sejm term %d loaded: mps=%d clubs=%d committees=%d proceedings=%d",
                                term,
                                sres.mps_count,
                                sres.clubs_count,
                                sres.committees_count,
                                sres.proceedings_count,
                            )
                        except Exception as exc:
                            _logger.warning(
                                "Sejm term %d fetch/load failed (continuing): %s",
                                term,
                                exc,
                                exc_info=True,
                            )
                        await asyncio.sleep(1.0)
                emit_pipeline_stage_log(
                    "poland_history",
                    "sejm_multi_term",
                    duration_ms=(time.perf_counter() - t_st) * 1000.0,
                    stats={
                        "terms_loaded": sejm_terms_loaded,
                        "mps_loaded": sejm_mps_loaded,
                    },
                )

        async with httpx.AsyncClient(
            timeout=fetch_cfg.timeout_seconds,
            headers={"User-Agent": fetch_cfg.user_agent},
            follow_redirects=True,
        ) as http_client:
            # ── 2. English Wikipedia `YYYY_in_Poland` Chronologies ──
            if "wiki-en" in active_sources:
                t_st = time.perf_counter()
                with pipeline_log_context("poland_history", stage="wiki_en_poland"):
                    en_titles = [
                        f"{y}_in_Poland" for y in range(start_year, end_year + 1)
                    ]
                    pages = await _fetch_wiki_pages_batch(
                        http_client, EN_WIKI_API, en_titles, retry_policy
                    )
                    for yr in range(start_year, end_year + 1):
                        pg_key = f"{yr}_in_Poland"
                        wt = pages.get(pg_key) or pages.get(pg_key.replace("_", " "))
                        if not wt:
                            continue
                        parsed = parse_year_chronology_wikitext(
                            yr, wt, language="en", wiki_page=pg_key
                        )
                        if not parsed:
                            continue
                        ds = transform_historical_wiki_events(
                            parsed, known_by_name=known_by_name
                        )
                        await _persist_slice(ds, "wiki_en", str(yr))
                        wiki_en_events += len(parsed)
                    _logger.info(
                        "English Wikipedia YYYY_in_Poland complete: %d dated events (%d..%d)",
                        wiki_en_events,
                        start_year,
                        end_year,
                    )
                    emit_pipeline_stage_log(
                        "poland_history",
                        "wiki_en_poland",
                        duration_ms=(time.perf_counter() - t_st) * 1000.0,
                        stats={"events": wiki_en_events},
                    )

            # ── 3. Polish Wikipedia `YYYY` (`Wydarzenia w Polsce`) Chronologies ──
            if "wiki-pl" in active_sources:
                t_st = time.perf_counter()
                with pipeline_log_context("poland_history", stage="wiki_pl_poland"):
                    pl_titles = [str(y) for y in range(start_year, end_year + 1)]
                    pages_pl = await _fetch_wiki_pages_batch(
                        http_client, PL_WIKI_API, pl_titles, retry_policy
                    )
                    for yr in range(start_year, end_year + 1):
                        wt = pages_pl.get(str(yr))
                        if not wt:
                            continue
                        parsed = parse_year_chronology_wikitext(
                            yr, wt, language="pl", wiki_page=str(yr)
                        )
                        if not parsed:
                            continue
                        ds = transform_historical_wiki_events(
                            parsed, known_by_name=known_by_name
                        )
                        await _persist_slice(ds, "wiki_pl", str(yr))
                        wiki_pl_events += len(parsed)
                        _logger.info(
                            "Polish Wikipedia %d: %d events (%d entities, %d connections)",
                            yr,
                            len(parsed),
                            ds.entities.height,
                            ds.connections.height,
                        )
                    emit_pipeline_stage_log(
                        "poland_history",
                        "wiki_pl_poland",
                        duration_ms=(time.perf_counter() - t_st) * 1000.0,
                        stats={"events": wiki_pl_events},
                    )

            # ── 4. English Wikipedia `Portal:Current_events` Poland-Scoped Sweep ──
            if "wiki-portal" in active_sources:
                t_st = time.perf_counter()
                with pipeline_log_context("poland_history", stage="wiki_portal_poland"):
                    today_d = datetime.now(UTC).date()
                    async with WikiCurrentEventsClient(
                        fetch_cfg, http_client=http_client, retry_policy=retry_policy
                    ) as portal:
                        for yr in range(max(2005, start_year), end_year + 1):
                            d_start = date(yr, 1, 1)
                            d_end = min(date(yr, 12, 31), today_d)
                            if d_start > d_end:
                                continue
                            try:
                                span_days = (d_end - d_start).days + 1
                                pres = await portal.fetch_range(
                                    days=span_days,
                                    end_date=d_end,
                                    known_by_name=known_by_name,
                                    allowed_countries=frozenset({"PL"}),
                                )
                                await _persist_slice(
                                    pres.dataset, "wiki_portal", str(yr)
                                )
                                wiki_portal_events += pres.events_extracted
                                _logger.info(
                                    "Portal:Current_events %d (Poland): %d events, %d pubs",
                                    yr,
                                    pres.events_extracted,
                                    pres.publications_extracted,
                                )
                            except Exception as exc:
                                _logger.warning(
                                    "Portal:Current_events %d failed (continuing): %s",
                                    yr,
                                    exc,
                                )
                    emit_pipeline_stage_log(
                        "poland_history",
                        "wiki_portal_poland",
                        duration_ms=(time.perf_counter() - t_st) * 1000.0,
                        stats={"events": wiki_portal_events},
                    )

            # ── 5. GDELT 1.0 Historical Polish Press Archives (`2013-04-01`..`end_year`) ──
            if "gdelt1" in active_sources:
                t_st = time.perf_counter()
                with pipeline_log_context(
                    "poland_history", stage="gdelt1_poland_press"
                ):
                    step = max(1, int(gdelt_step_days))
                    cur_d = max(date(2013, 4, 1), date(start_year, 1, 1))
                    end_d = min(
                        date(end_year, 12, 31),
                        datetime.now(UTC).date() - timedelta(days=1),
                    )
                    while cur_d <= end_d:
                        ymd = cur_d.strftime("%Y%m%d")
                        zip_url = f"{GDELT1_EVENTS_BASE}/{ymd}.export.CSV.zip"
                        try:
                            resp = await http_client.get(zip_url, timeout=20.0)
                            if resp.status_code == 200 and resp.content:
                                with zipfile.ZipFile(io.BytesIO(resp.content)) as zf:
                                    first_name = zf.namelist()[0]
                                    tsv_text = zf.read(first_name).decode(
                                        "utf-8", errors="replace"
                                    )
                                ds_g = parse_gdelt1_poland_tsv(
                                    tsv_text,
                                    known_people_by_norm=pl_people,
                                    min_mentions=gdelt_min_mentions,
                                    max_events_per_day=gdelt_max_events_per_day,
                                )
                                await _persist_slice(ds_g, "gdelt1", ymd)
                                ev_cnt = ds_g.entities.filter(
                                    pl.col("entity_type") == "event"
                                ).height
                                gdelt1_events_loaded += ev_cnt
                                gdelt1_days_processed += 1
                                if gdelt1_days_processed % 25 == 0:
                                    _logger.info(
                                        "GDELT 1.0 Poland press progress: %d days processed (latest=%s, %d events)",
                                        gdelt1_days_processed,
                                        ymd,
                                        gdelt1_events_loaded,
                                    )
                        except (
                            httpx.HTTPError,
                            httpx.TimeoutException,
                            zipfile.BadZipFile,
                            OSError,
                        ) as exc:
                            _logger.warning(
                                "GDELT 1.0 archive %s skipped: %s", ymd, str(exc)[:180]
                            )
                        cur_d += timedelta(days=step)
                    emit_pipeline_stage_log(
                        "poland_history",
                        "gdelt1_poland_press",
                        duration_ms=(time.perf_counter() - t_st) * 1000.0,
                        stats={
                            "days_processed": gdelt1_days_processed,
                            "events": gdelt1_events_loaded,
                        },
                    )

        # ── 6. Polish Declension & Leader Surname Relinking on Historical Events ──
        if (
            target_db
            and database_url
            and ("relink" in active_sources or "wiki-pl" in active_sources)
        ):
            t_st = time.perf_counter()
            with pipeline_log_context("poland_history", stage="relink_polish_events"):
                relinked = await relink_polish_historical_events_sql(
                    database_url, pl_people=pl_people
                )
                total_conns += relinked
                _logger.info(
                    "Polish declension relinker added %d historical person->event connections",
                    relinked,
                )
                emit_pipeline_stage_log(
                    "poland_history",
                    "relink_polish_events",
                    duration_ms=(time.perf_counter() - t_st) * 1000.0,
                    stats={"connections_added": relinked},
                )

    duration_ms = round((time.perf_counter() - t0) * 1000.0, 2)
    return PolandHistoryStats(
        start_year=start_year,
        end_year=end_year,
        sources_run=active_sources,
        wiki_en_events=wiki_en_events,
        wiki_pl_events=wiki_pl_events,
        wiki_portal_events=wiki_portal_events,
        sejm_terms_loaded=sejm_terms_loaded,
        sejm_mps_loaded=sejm_mps_loaded,
        gdelt1_days_processed=gdelt1_days_processed,
        gdelt1_events_loaded=gdelt1_events_loaded,
        total_entities_loaded=total_ents,
        total_connections_loaded=total_conns,
        total_sources_loaded=total_srcs,
        parquet_slices_written=parquet_slices,
        duration_ms=duration_ms,
    )
