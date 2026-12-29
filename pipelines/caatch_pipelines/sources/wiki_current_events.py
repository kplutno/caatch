"""Wikipedia Current Events Portal adapter (curated daily global/EU/US/Polish events).

Fetches daily `Portal:Current_events/YYYY_Month_D` wikitext pages in batches of 50
via the MediaWiki Action API (~8 HTTP calls for an entire 365-day year!), extracts
structured dated Events, resolves linked Wikipedia people/places/orgs against the
existing catalog, and turns cited external news links into first-class `Publication`
entities with `MENTIONS` connections.
"""

import asyncio
import re
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from typing import Any, Self
from urllib.parse import quote

import httpx
import polars as pl

from caatch_pipelines.config import FetchConfig
from caatch_pipelines.geo import COUNTRIES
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
from caatch_pipelines.sources.gdelt import normalize_entity_name
from caatch_pipelines.text_utils import clean_display_text
from caatch_pipelines.transform import TransformedDataset

WIKIPEDIA_API_URL = "https://en.wikipedia.org/w/api.php"

_MONTH_NAMES: tuple[str, ...] = (
    "",
    "January",
    "February",
    "March",
    "April",
    "May",
    "June",
    "July",
    "August",
    "September",
    "October",
    "November",
    "December",
)

_SECTION_RE = re.compile(r"^'''([^']+)'''\s*$")
_WIKILINK_RE = re.compile(r"\[\[([^|\]]+?)(?:\|([^\]]+?))?\]\]")
_EXTLINK_RE = re.compile(r"\[(https?://[^\s\]]+)(?:\s+([^\]]+))?\]?")
_BOLD_ITALIC_RE = re.compile(r"'{2,5}")
_HTML_COMMENT_RE = re.compile(r"<!--.*?-->", re.DOTALL)
_TEMPLATE_RE = re.compile(r"\{\{[^{}]*\}\}")
_WS_RE = re.compile(r"\s+")

_COUNTRY_BY_NORM: dict[str, tuple[str, str]] = {
    normalize_entity_name(c.name): (c.iso2, c.name) for c in COUNTRIES
}
_COUNTRY_BY_NORM.update(
    {
        "united states": ("US", "United States"),
        "u s": ("US", "United States"),
        "us": ("US", "United States"),
        "uk": ("GB", "United Kingdom"),
        "britain": ("GB", "United Kingdom"),
        "russia": ("RU", "Russia"),
        "ukraine": ("UA", "Ukraine"),
        "poland": ("PL", "Poland"),
        "germany": ("DE", "Germany"),
        "france": ("FR", "France"),
        "european union": ("BE", "Belgium"),
    }
)


@dataclass(frozen=True)
class ParsedPortalEvent:
    event_date: date
    category: str
    topic: str | None
    headline: str
    wiki_titles: tuple[str, ...]
    citations: tuple[tuple[str, str | None], ...]


@dataclass(frozen=True)
class WikiEventsResult:
    dataset: TransformedDataset
    days_fetched: int
    events_extracted: int
    publications_extracted: int


def portal_title_for_date(d: date) -> str:
    return f"Portal:Current_events/{d.year}_{_MONTH_NAMES[d.month]}_{d.day}"


def _clean_wikitext_sentence(raw: str) -> str:
    text = _HTML_COMMENT_RE.sub("", raw)
    # Remove external citations from headline text
    text = _EXTLINK_RE.sub("", text)
    # Replace [[Target|Label]] -> Label and [[Target]] -> Target
    text = _WIKILINK_RE.sub(lambda m: m.group(2) or m.group(1), text)
    text = _TEMPLATE_RE.sub("", text)
    text = _BOLD_ITALIC_RE.sub("", text)
    # Clean dangling trailing parens left after citation stripping
    text = re.sub(r"\(\s*\)", "", text)
    text = clean_display_text(text)
    return text.strip(" ;,-")


def parse_portal_day_wikitext(
    wikitext: str, event_date: date
) -> list[ParsedPortalEvent]:
    """Parse one `Portal:Current_events/YYYY_Month_D` page into structured events."""
    events: list[ParsedPortalEvent] = []
    category = "Current events"
    parent_topics: dict[int, tuple[str, list[str]]] = {}

    for raw_line in wikitext.splitlines():
        line = raw_line.strip()
        if not line or line.startswith(("{{", "<!--", "|", "}", "[[Category:")):
            continue

        sec_match = _SECTION_RE.match(line)
        if sec_match:
            category = sec_match.group(1).strip()
            parent_topics.clear()
            continue

        if not line.startswith("*"):
            continue

        depth = len(line) - len(line.lstrip("*"))
        body = line[depth:].strip()
        if not body:
            continue

        titles_on_line = [
            m.group(1).split("#", 1)[0].strip()
            for m in _WIKILINK_RE.finditer(body)
            if not m.group(1).startswith(("File:", "Image:", "Category:", "Portal:"))
        ]
        citations: list[tuple[str, str | None]] = []
        for m in _EXTLINK_RE.finditer(body):
            url = m.group(1).rstrip(").,;")
            label_raw = (m.group(2) or "").strip()
            label_clean = _BOLD_ITALIC_RE.sub("", label_raw).strip("() ") or None
            if url.startswith(("http://", "https://")):
                citations.append((url, label_clean))

        clean_text = _clean_wikitext_sentence(body)
        if not clean_text:
            continue

        # Short depth-1 / depth-2 lines without external citations are grouping headers
        # (e.g. `* [[2026 Cuban crisis]]`); record as context for child bullet items.
        if depth <= 2 and not citations and len(clean_text) <= 85:
            parent_topics[depth] = (clean_text, titles_on_line)
            for deeper in list(parent_topics.keys()):
                if deeper > depth:
                    del parent_topics[deeper]
            continue

        if len(clean_text) < 25:
            continue

        # Combine topic context + wiki titles from ancestor bullets
        topic_parts: list[str] = []
        combined_titles: list[str] = []
        for lvl in sorted(parent_topics.keys()):
            if lvl < depth:
                t_name, t_links = parent_topics[lvl]
                topic_parts.append(t_name)
                combined_titles.extend(t_links)
        combined_titles.extend(titles_on_line)
        unique_titles = tuple(dict.fromkeys(t for t in combined_titles if t))

        headline = (
            clean_text if len(clean_text) <= 200 else clean_text[:197].rstrip() + "..."
        )
        events.append(
            ParsedPortalEvent(
                event_date=event_date,
                category=category,
                topic=" · ".join(topic_parts) if topic_parts else None,
                headline=headline,
                wiki_titles=unique_titles,
                citations=tuple(citations),
            )
        )

    return events


def transform_portal_events(
    parsed_events: list[ParsedPortalEvent],
    *,
    known_by_name: dict[tuple[str, str], str] | None = None,
    allowed_countries: frozenset[str] | None = None,
    fetched_at: datetime | None = None,
) -> TransformedDataset:
    """Convert parsed Wikipedia Current Events into Caatch Parquet tables."""
    now = fetched_at or datetime.now(UTC)
    now_naive = now.replace(tzinfo=None)
    ingest_date = now.date()
    name_index = dict(known_by_name or {})

    entity_records: list[dict[str, Any]] = []
    connection_records: list[dict[str, Any]] = []
    source_records: list[dict[str, Any]] = []
    catalog_records: list[dict[str, Any]] = []
    pub_engine = PublicationEngine(fetched_at=now)

    for ev in parsed_events:
        # Detect country from wiki links for geo tagging & optional scope filtering
        c_code: str | None = None
        c_name: str | None = None
        for title in ev.wiki_titles:
            norm = normalize_entity_name(title)
            if norm in _COUNTRY_BY_NORM:
                c_code, c_name = _COUNTRY_BY_NORM[norm]
                break

        if allowed_countries and (c_code is None or c_code not in allowed_countries):
            # When scoped to specific countries (e.g. PL), drop unscoped or out-of-scope
            # global events unless the headline explicitly mentions an allowed country
            # or a known actor when c_code matches.
            hl_low = ev.headline.lower()
            mentions_allowed_country = any(
                (norm in hl_low and code in allowed_countries and len(norm) >= 4)
                for norm, (code, _cname) in _COUNTRY_BY_NORM.items()
            ) or (
                "PL" in allowed_countries
                and any(
                    kw in hl_low
                    for kw in ("polish", "warsaw", "krakow", "gdansk", "sejm")
                )
            )
            if not mentions_allowed_country:
                continue
            if c_code is None and len(allowed_countries) == 1:
                only_cc = next(iter(allowed_countries))
                c_code = only_cc
                c_name = next(
                    (cn for cc, cn in _COUNTRY_BY_NORM.values() if cc == only_cc),
                    only_cc,
                )

        day_str = ev.event_date.isoformat()
        ev_dt = datetime(ev.event_date.year, ev.event_date.month, ev.event_date.day)
        ev_key = f"{day_str}:{normalize_entity_name(ev.headline)[:90]}"
        ev_id = entity_uuid("wiki_portal_event", ev_key)
        portal_page = portal_title_for_date(ev.event_date)
        portal_url = f"https://en.wikipedia.org/wiki/{quote(portal_page, safe=':/_')}"

        desc_parts = [ev.category]
        if ev.topic:
            desc_parts.append(ev.topic)
        if c_name:
            desc_parts.append(c_name)
        desc = " · ".join(desc_parts)

        entity_records.append(
            {
                "id": ev_id,
                "entity_type": "event",
                "external_id": f"wce:{ev_id[:12]}",
                "name": ev.headline,
                "description": desc,
                "url": None,
                "publisher": None,
                "country_code": c_code,
                "country_name": c_name,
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
        source_records.append(
            {
                "id": source_uuid("event", ev_id, "wikipedia", portal_url),
                "target_type": "event",
                "target_id": ev_id,
                "source_name": "wikipedia",
                "external_id": portal_page,
                "url": portal_url,
                "title": f"Wikipedia Current Events ({day_str})",
                "revision_id": None,
                "published_at": ev_dt,
                "source_updated_at": None,
                "fetched_at": now,
                "ingest_date": ingest_date,
            }
        )
        catalog_records.append(
            {
                "source_name": "wikipedia_portal",
                "external_id": f"wce:{ev_id[:12]}",
                "entity_id": ev_id,
                "entity_type": "event",
                "revision_id": day_str,
                "upstream_modified": day_str,
                "content_hash": content_hash(
                    {"id": ev_id, "name": ev.headline, "date": day_str}
                ),
                "last_fetched_at": now,
                "status": "active",
            }
        )

        # Link to known people (ATTENDED) & known places (LOCATED_IN)
        linked_people: list[str] = []
        linked_orgs: list[str] = []
        linked_places: set[str] = set()
        for title in ev.wiki_titles:
            norm = normalize_entity_name(title)
            if not norm:
                continue
            pid = name_index.get(("person", norm))
            if pid and pid not in linked_people:
                linked_people.append(pid)
                cid = connection_uuid(pid, ev_id, "ATTENDED", None, None)
                connection_records.append(
                    {
                        "id": cid,
                        "source_id": pid,
                        "target_id": ev_id,
                        "label": "ATTENDED",
                        "description": f"{ev.category}",
                        "start_time": None,
                        "end_time": None,
                        "updated_at": now,
                        "ingest_date": ingest_date,
                    }
                )
                continue

            oid = name_index.get(("organization", norm))
            if oid and oid not in linked_orgs:
                linked_orgs.append(oid)
                continue

            pl_id = name_index.get(("place", norm))
            if pl_id and pl_id not in linked_places:
                linked_places.add(pl_id)
                cid = connection_uuid(ev_id, pl_id, "LOCATED_IN", None, None)
                connection_records.append(
                    {
                        "id": cid,
                        "source_id": ev_id,
                        "target_id": pl_id,
                        "label": "LOCATED_IN",
                        "description": "Event location",
                        "start_time": None,
                        "end_time": None,
                        "updated_at": now,
                        "ingest_date": ingest_date,
                    }
                )

        # Turn cited external news links into first-class Publications + MENTIONS
        for cite_url, cite_pub in ev.citations[:3]:
            pub_id = pub_engine.register_publication(
                url=cite_url,
                title=ev.headline,
                published_at=ev_dt,
                description=desc,
                publisher=cite_pub,
                source_name="wiki_current_events",
                country_code=c_code,
                country_name=c_name,
            )
            if not pub_id:
                continue
            pub_engine.link_mention(
                publication_id=pub_id,
                target_id=ev_id,
                target_type="event",
                description="Reports on event",
                source_url=cite_url,
                source_name="wiki_current_events",
                published_at=ev_dt,
            )
            for pid in linked_people[:4]:
                pub_engine.link_mention(
                    publication_id=pub_id,
                    target_id=pid,
                    target_type="person",
                    description="Mentions person",
                    source_url=cite_url,
                    source_name="wiki_current_events",
                    published_at=ev_dt,
                )
            for oid in linked_orgs[:3]:
                pub_engine.link_mention(
                    publication_id=pub_id,
                    target_id=oid,
                    target_type="organization",
                    description="Mentions organization",
                    source_url=cite_url,
                    source_name="wiki_current_events",
                    published_at=ev_dt,
                )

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


class WikiCurrentEventsClient:
    """Async batched client for Wikipedia's daily Current Events Portal."""

    def __init__(
        self,
        fetch_config: FetchConfig,
        *,
        http_client: httpx.AsyncClient | None = None,
        retry_policy: RetryPolicy | None = None,
        api_url: str = WIKIPEDIA_API_URL,
    ) -> None:
        self._cfg = fetch_config
        self._api_url = api_url
        self._retry_policy = retry_policy or RetryPolicy(
            max_attempts=4, base_delay_seconds=1.0, max_delay_seconds=15.0
        )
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

    async def fetch_range(
        self,
        *,
        days: int = 365,
        end_date: date | None = None,
        known_by_name: dict[tuple[str, str], str] | None = None,
        allowed_countries: frozenset[str] | None = None,
        fetched_at: datetime | None = None,
    ) -> WikiEventsResult:
        """Fetch `days` daily Current Events pages in batches of 50 (only ~8 requests/year!)."""
        end = end_date or datetime.now(UTC).date()
        dates = [end - timedelta(days=i) for i in range(days)]
        title_to_date = {portal_title_for_date(d): d for d in dates}
        titles = list(title_to_date.keys())

        sem = asyncio.Semaphore(4)

        async def _fetch_batch(batch: list[str]) -> list[ParsedPortalEvent]:
            async with sem:

                async def _get() -> dict[str, Any]:
                    resp = await self._client.get(
                        self._api_url,
                        params={
                            "action": "query",
                            "format": "json",
                            "formatversion": "2",
                            "prop": "revisions",
                            "rvprop": "content",
                            "rvslots": "main",
                            "titles": "|".join(batch),
                        },
                    )
                    resp.raise_for_status()
                    data: dict[str, Any] = resp.json()
                    return data

                try:
                    payload = await retry_async(
                        _get,
                        policy=self._retry_policy,
                        retry_on=(httpx.HTTPError, httpx.TimeoutException),
                    )
                except (httpx.HTTPError, httpx.TimeoutException):
                    return []

                query = payload.get("query", {})
                norm_inv = {
                    item["to"]: item["from"] for item in query.get("normalized", [])
                }
                parsed: list[ParsedPortalEvent] = []
                for page in query.get("pages", []):
                    if not isinstance(page, dict) or page.get("missing"):
                        continue
                    p_title = str(page.get("title") or "")
                    orig_title = norm_inv.get(p_title, p_title.replace(" ", "_"))
                    ev_date = title_to_date.get(orig_title) or title_to_date.get(
                        p_title.replace(" ", "_")
                    )
                    if ev_date is None:
                        continue
                    revs = page.get("revisions") or []
                    if not revs:
                        continue
                    content = (
                        revs[0].get("slots", {}).get("main", {}).get("content") or ""
                    )
                    if content:
                        parsed.extend(parse_portal_day_wikitext(content, ev_date))
                return parsed

        batches = [titles[i : i + 50] for i in range(0, len(titles), 50)]
        parts = await asyncio.gather(*(_fetch_batch(b) for b in batches))
        all_events = [ev for part in parts for ev in part]

        ds = transform_portal_events(
            all_events,
            known_by_name=known_by_name,
            allowed_countries=allowed_countries,
            fetched_at=fetched_at,
        )
        return WikiEventsResult(
            dataset=ds,
            days_fetched=len(dates),
            events_extracted=ds.entities_of_type("event").height,
            publications_extracted=ds.entities_of_type("publication").height,
        )
