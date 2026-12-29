"""Publication Engine: URL canonicalization, outlet normalization, mention linking & RSS ingestion.

Turns news articles, posts, press releases, and external citations into first-class
`publication` entities connected to Events, People, Organizations, and Places via
`Publication —MENTIONS→ <Entity>` edges.
"""

import asyncio
import email.utils
import html
import re
import unicodedata
import xml.etree.ElementTree as ET
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any
from urllib.parse import parse_qsl, urlencode, urlparse, urlunparse

import httpx
import polars as pl

from caatch_ingestion.config import FetchConfig
from caatch_ingestion.ids import connection_uuid, content_hash, entity_uuid, source_uuid
from caatch_ingestion.retry import RetryPolicy, retry_async
from caatch_ingestion.schemas import (
    CATALOG_SCHEMA,
    CONNECTION_SCHEMA,
    ENTITY_SCHEMA,
    SOURCE_SCHEMA,
    empty_frame,
    is_allowed_connection,
)
from caatch_ingestion.transform import TransformedDataset

_TRACKING_PARAMS: frozenset[str] = frozenset(
    {
        "fbclid",
        "gclid",
        "dclid",
        "msclkid",
        "mc_cid",
        "mc_eid",
        "ocid",
        "ref",
        "ref_src",
        "ref_url",
        "src",
        "smid",
        "taid",
        "si",
        "s",
        "cmpid",
        "ncid",
        "ns_mchannel",
        "ns_source",
        "ns_campaign",
    }
)

_HTML_TAG_RE = re.compile(r"<[^>]+>")
_WS_RE = re.compile(r"\s+")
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

PUBLISHER_COUNTRIES: dict[str, tuple[str, str]] = {
    "PAP": ("PL", "Poland"),
    "TVN24": ("PL", "Poland"),
    "Onet": ("PL", "Poland"),
    "Rzeczpospolita": ("PL", "Poland"),
    "Gazeta Wyborcza": ("PL", "Poland"),
    "Polsat News": ("PL", "Poland"),
    "RMF24": ("PL", "Poland"),
    "Interia": ("PL", "Poland"),
    "OKO.press": ("PL", "Poland"),
    "wPolityce.pl": ("PL", "Poland"),
    "Do Rzeczy": ("PL", "Poland"),
    "Niezależna.pl": ("PL", "Poland"),
    "TVP Info": ("PL", "Poland"),
    "Gazeta.pl": ("PL", "Poland"),
    "Notes from Poland": ("PL", "Poland"),
    "Sejm RP": ("PL", "Poland"),
    "Deutsche Welle": ("DE", "Germany"),
    "France 24": ("FR", "France"),
    "BBC": ("GB", "United Kingdom"),
    "The Guardian": ("GB", "United Kingdom"),
    "Financial Times": ("GB", "United Kingdom"),
    "The New York Times": ("US", "United States"),
    "The Washington Post": ("US", "United States"),
    "The Wall Street Journal": ("US", "United States"),
    "CNN": ("US", "United States"),
    "Fox News": ("US", "United States"),
    "The Kyiv Independent": ("UA", "Ukraine"),
}


def _fold_latin_text(raw: str) -> str:
    """Fold diacritics (including Polish ł/Ł, ß, ø, æ) into lowercase ASCII words."""
    translit = raw.translate(_LATIN_TRANSLIT)
    folded = (
        unicodedata.normalize("NFKD", translit)
        .encode("ascii", "ignore")
        .decode("ascii")
    )
    return re.sub(r"[^a-z0-9]+", " ", folded.lower()).strip()


PUBLISHER_NAMES: dict[str, str] = {
    "reuters.com": "Reuters",
    "apnews.com": "Associated Press",
    "bbc.com": "BBC",
    "bbc.co.uk": "BBC",
    "bbci.co.uk": "BBC",
    "politico.eu": "Politico Europe",
    "politico.com": "Politico",
    "euronews.com": "Euronews",
    "euractiv.com": "Euractiv",
    "dw.com": "Deutsche Welle",
    "france24.com": "France 24",
    "nytimes.com": "The New York Times",
    "washingtonpost.com": "The Washington Post",
    "theguardian.com": "The Guardian",
    "ft.com": "Financial Times",
    "wsj.com": "The Wall Street Journal",
    "bloomberg.com": "Bloomberg",
    "cnn.com": "CNN",
    "foxnews.com": "Fox News",
    "aljazeera.com": "Al Jazeera",
    "pap.pl": "PAP",
    "tvn24.pl": "TVN24",
    "onet.pl": "Onet",
    "rp.pl": "Rzeczpospolita",
    "wyborcza.pl": "Gazeta Wyborcza",
    "polsatnews.pl": "Polsat News",
    "rmf24.pl": "RMF24",
    "interia.pl": "Interia",
    "oko.press": "OKO.press",
    "wpolityce.pl": "wPolityce.pl",
    "dorzeczy.pl": "Do Rzeczy",
    "niezalezna.pl": "Niezależna.pl",
    "tvp.info": "TVP Info",
    "gazeta.pl": "Gazeta.pl",
    "notesfrompoland.com": "Notes from Poland",
    "kyivindependent.com": "The Kyiv Independent",
    "en.wikipedia.org": "Wikipedia",
    "pl.wikipedia.org": "Wikipedia (PL)",
    "sejm.gov.pl": "Sejm RP",
    "consilium.europa.eu": "Council of the EU",
    "europarl.europa.eu": "European Parliament",
    "ec.europa.eu": "European Commission",
    "nato.int": "NATO",
    "whitehouse.gov": "The White House",
}


def canonicalize_url(raw_url: str) -> str:
    """Normalize a publication URL by stripping tracking params, fragments, and www prefix."""
    cleaned = raw_url.strip()
    if not cleaned:
        return ""
    try:
        parsed = urlparse(cleaned)
    except ValueError:
        return cleaned

    scheme = (parsed.scheme or "https").lower()
    if scheme not in {"http", "https"}:
        return cleaned
    host = (parsed.netloc or "").lower().removeprefix("www.")
    if not host:
        return cleaned

    path = parsed.path or "/"
    if path != "/" and path.endswith("/"):
        path = path.rstrip("/")

    kept_params = [
        (k, v)
        for k, v in parse_qsl(parsed.query, keep_blank_values=False)
        if not k.lower().startswith("utm_") and k.lower() not in _TRACKING_PARAMS
    ]
    kept_params.sort()
    query = urlencode(kept_params)

    return urlunparse((scheme, host, path, "", query, ""))


def resolve_publisher(raw_url: str) -> str:
    """Extract a clean human-readable publisher/outlet name from a URL."""
    try:
        host = (urlparse(raw_url).netloc or "").lower().removeprefix("www.")
    except ValueError:
        return "Web"
    if not host:
        return "Web"
    if host in PUBLISHER_NAMES:
        return PUBLISHER_NAMES[host]
    # Check parent registrable domain (e.g., feeds.bbci.co.uk -> bbc.co.uk / bbci.co.uk)
    parts = host.split(".")
    if len(parts) >= 2:
        tail2 = ".".join(parts[-2:])
        if tail2 in PUBLISHER_NAMES:
            return PUBLISHER_NAMES[tail2]
    if len(parts) >= 3:
        tail3 = ".".join(parts[-3:])
        if tail3 in PUBLISHER_NAMES:
            return PUBLISHER_NAMES[tail3]
    return host


def _strip_html(raw: str | None, max_len: int = 320) -> str | None:
    if not raw:
        return None
    unescaped = html.unescape(_HTML_TAG_RE.sub(" ", raw))
    cleaned = _WS_RE.sub(" ", unescaped).strip()
    if not cleaned:
        return None
    if len(cleaned) > max_len:
        cleaned = cleaned[: max_len - 1].rstrip() + "…"
    return cleaned


class PublicationEngine:
    """In-memory batch builder turning article/post URLs into `publication` entities + MENTIONS."""

    def __init__(self, *, fetched_at: datetime | None = None) -> None:
        self._now = fetched_at or datetime.now(UTC)
        self._now_naive = self._now.replace(tzinfo=None)
        self._ingest_date = self._now.date()
        self._pub_ids_by_url: dict[str, str] = {}
        self.entity_records: list[dict[str, Any]] = []
        self.connection_records: list[dict[str, Any]] = []
        self.source_records: list[dict[str, Any]] = []
        self.catalog_records: list[dict[str, Any]] = []

    def register_publication(
        self,
        *,
        url: str,
        title: str,
        published_at: datetime | None = None,
        source_updated_at: datetime | None = None,
        description: str | None = None,
        publisher: str | None = None,
        source_name: str = "gdelt_news",
        external_id: str | None = None,
        revision_id: str | None = None,
        country_code: str | None = None,
        country_name: str | None = None,
        region: str | None = None,
        city: str | None = None,
        latitude: float | None = None,
        longitude: float | None = None,
    ) -> str | None:
        """Canonicalize a URL, register a `publication` entity once, and return its UUID."""
        canon_url = canonicalize_url(url)
        if not canon_url or not canon_url.startswith(("http://", "https://")):
            return None

        if canon_url in self._pub_ids_by_url:
            return self._pub_ids_by_url[canon_url]

        pub_id = entity_uuid("publication", canon_url)
        self._pub_ids_by_url[canon_url] = pub_id

        outlet = publisher or resolve_publisher(canon_url)
        clean_title = _strip_html(title, max_len=220) or f"{outlet} publication"
        clean_desc = _strip_html(description, max_len=360) or f"Published by {outlet}"
        pub_dt = published_at.replace(tzinfo=None) if published_at else None
        upd_dt = source_updated_at.replace(tzinfo=None) if source_updated_at else None

        self.entity_records.append(
            {
                "id": pub_id,
                "entity_type": "publication",
                "external_id": external_id or f"pub:{pub_id[:12]}",
                "name": clean_title,
                "description": clean_desc,
                "url": canon_url,
                "publisher": outlet,
                "country_code": country_code,
                "country_name": country_name,
                "region": region,
                "city": city,
                "latitude": latitude,
                "longitude": longitude,
                "place_kind": None,
                "occurred_at": None,
                "ended_at": None,
                "published_at": pub_dt,
                "source_updated_at": upd_dt,
                "ingested_at": self._now_naive,
                "updated_at": self._now,
                "ingest_date": self._ingest_date,
            }
        )
        self.source_records.append(
            {
                "id": source_uuid("publication", pub_id, source_name, canon_url),
                "target_type": "publication",
                "target_id": pub_id,
                "source_name": source_name,
                "external_id": external_id or canon_url[:80],
                "url": canon_url,
                "title": f"{outlet}: {clean_title[:120]}",
                "revision_id": revision_id,
                "published_at": pub_dt,
                "source_updated_at": upd_dt,
                "fetched_at": self._now,
                "ingest_date": self._ingest_date,
            }
        )
        effective_mod = upd_dt or pub_dt
        self.catalog_records.append(
            {
                "source_name": source_name,
                "external_id": canon_url,
                "entity_id": pub_id,
                "entity_type": "publication",
                "revision_id": revision_id,
                "upstream_modified": effective_mod.isoformat()
                if effective_mod is not None
                else None,
                "content_hash": content_hash(
                    {"id": pub_id, "url": canon_url, "title": clean_title}
                ),
                "last_fetched_at": self._now,
                "status": "active",
            }
        )
        return pub_id

    def link_mention(
        self,
        *,
        publication_id: str,
        target_id: str,
        target_type: str,
        description: str = "Mentions",
        source_url: str | None = None,
        source_name: str = "gdelt_news",
        revision_id: str | None = None,
        published_at: datetime | None = None,
        source_updated_at: datetime | None = None,
    ) -> str | None:
        """Create a validated `Publication —MENTIONS→ <target>` connection."""
        if not is_allowed_connection("publication", "MENTIONS", target_type):
            return None
        if publication_id == target_id:
            return None
        cid = connection_uuid(publication_id, target_id, "MENTIONS", None, None)
        self.connection_records.append(
            {
                "id": cid,
                "source_id": publication_id,
                "target_id": target_id,
                "label": "MENTIONS",
                "description": description,
                "start_time": None,
                "end_time": None,
                "updated_at": self._now,
                "ingest_date": self._ingest_date,
            }
        )
        if source_url:
            canon = canonicalize_url(source_url)
            pub_dt = published_at.replace(tzinfo=None) if published_at else None
            upd_dt = (
                source_updated_at.replace(tzinfo=None) if source_updated_at else None
            )
            self.source_records.append(
                {
                    "id": source_uuid("connection", cid, source_name, canon),
                    "target_type": "connection",
                    "target_id": cid,
                    "source_name": source_name,
                    "external_id": canon[:80],
                    "url": canon,
                    "title": f"{resolve_publisher(canon)}: {description}",
                    "revision_id": revision_id,
                    "published_at": pub_dt,
                    "source_updated_at": upd_dt,
                    "fetched_at": self._now,
                    "ingest_date": self._ingest_date,
                }
            )
        return cid

    def to_dataset(self) -> TransformedDataset:
        """Materialize accumulated publications, MENTIONS connections, and sources as Polars tables."""
        entities_df = (
            pl.DataFrame(self.entity_records, schema=ENTITY_SCHEMA)
            .sort("updated_at")
            .unique(subset=["id"], keep="last")
            if self.entity_records
            else empty_frame(ENTITY_SCHEMA)
        )
        connections_df = (
            pl.DataFrame(self.connection_records, schema=CONNECTION_SCHEMA)
            .sort("updated_at")
            .unique(subset=["id"], keep="last")
            if self.connection_records
            else empty_frame(CONNECTION_SCHEMA)
        )
        sources_df = (
            pl.DataFrame(self.source_records, schema=SOURCE_SCHEMA)
            .sort("fetched_at")
            .unique(subset=["id"], keep="last")
            if self.source_records
            else empty_frame(SOURCE_SCHEMA)
        )
        catalog_df = (
            pl.DataFrame(self.catalog_records, schema=CATALOG_SCHEMA)
            .sort("last_fetched_at")
            .unique(subset=["source_name", "external_id"], keep="last")
            if self.catalog_records
            else empty_frame(CATALOG_SCHEMA)
        )
        return TransformedDataset(
            entities=entities_df,
            connections=connections_df,
            sources=sources_df,
            catalog=catalog_df,
        )


@dataclass(frozen=True)
class RssItem:
    title: str
    url: str
    description: str | None
    published_at: datetime | None
    publisher: str
    updated_at: datetime | None = None


def _parse_rss_datetime(raw: str | None) -> datetime | None:
    if not raw:
        return None
    raw_clean = raw.strip()
    try:
        dt = email.utils.parsedate_to_datetime(raw_clean)
        return dt.astimezone(UTC).replace(tzinfo=None)
    except (TypeError, ValueError):
        pass
    try:
        iso = raw_clean.replace("Z", "+00:00")
        dt = datetime.fromisoformat(iso)
        if dt.tzinfo is not None:
            dt = dt.astimezone(UTC).replace(tzinfo=None)
        return dt
    except ValueError:
        return None


def parse_feed_xml(
    xml_text: str, *, feed_url: str, max_items: int = 50
) -> list[RssItem]:
    """Parse RSS 2.0 or Atom XML into normalized `RssItem` records."""
    try:
        cleaned_xml = xml_text.lstrip("\ufeff").strip()
        root = ET.fromstring(cleaned_xml)
    except ET.ParseError:
        return []

    items: list[RssItem] = []
    default_publisher = resolve_publisher(feed_url)

    # RSS 2.0: <rss><channel><item>
    channel = root.find("channel")
    if channel is not None:
        ns_rss = {
            "atom": "http://www.w3.org/2005/Atom",
            "dc": "http://purl.org/dc/elements/1.1/",
        }
        feed_title = (channel.findtext("title") or "").strip()
        pub_label = default_publisher or feed_title or "RSS"
        for node in channel.findall("item")[:max_items]:
            title = (node.findtext("title") or "").strip()
            link = (node.findtext("link") or "").strip()
            if not title or not link:
                continue
            desc = _strip_html(node.findtext("description"))
            pub_dt = _parse_rss_datetime(
                node.findtext("pubDate")
                or node.findtext("dc:date", default="", namespaces=ns_rss)
            )
            upd_dt = _parse_rss_datetime(
                node.findtext("atom:updated", default="", namespaces=ns_rss)
                or node.findtext("updated")
            )
            if upd_dt is not None and pub_dt is not None and upd_dt == pub_dt:
                upd_dt = None
            items.append(
                RssItem(
                    title=title,
                    url=link,
                    description=desc,
                    published_at=pub_dt,
                    publisher=resolve_publisher(link) or pub_label,
                    updated_at=upd_dt,
                )
            )
        return items

    # Atom: <feed xmlns="..."><entry>
    ns = {"atom": "http://www.w3.org/2005/Atom"}
    entries = root.findall("atom:entry", ns) or root.findall("entry")
    for entry in entries[:max_items]:
        title = (
            entry.findtext("atom:title", default="", namespaces=ns)
            or entry.findtext("title", default="")
        ).strip()
        link = ""
        for link_el in entry.findall("atom:link", ns) or entry.findall("link"):
            href = link_el.attrib.get("href", "").strip()
            rel = link_el.attrib.get("rel", "alternate")
            if href and rel in {"alternate", ""}:
                link = href
                break
        if not title or not link:
            continue
        summary = _strip_html(
            entry.findtext("atom:summary", default="", namespaces=ns)
            or entry.findtext("summary", default="")
            or entry.findtext("atom:content", default="", namespaces=ns)
        )
        published_str = entry.findtext(
            "atom:published", default="", namespaces=ns
        ) or entry.findtext("published", default="")
        updated_str = entry.findtext(
            "atom:updated", default="", namespaces=ns
        ) or entry.findtext("updated", default="")
        pub_dt = _parse_rss_datetime(published_str) or _parse_rss_datetime(updated_str)
        upd_dt = _parse_rss_datetime(updated_str)
        if upd_dt is not None and pub_dt is not None and upd_dt <= pub_dt:
            upd_dt = None
        items.append(
            RssItem(
                title=title,
                url=link,
                description=summary,
                published_at=pub_dt,
                publisher=resolve_publisher(link) or default_publisher,
                updated_at=upd_dt,
            )
        )
    return items


async def fetch_rss_publications(
    feed_urls: list[str],
    *,
    fetch_config: FetchConfig,
    known_by_name: dict[tuple[str, str], str] | None = None,
    max_items_per_feed: int = 40,
    retry_policy: RetryPolicy | None = None,
    http_client: httpx.AsyncClient | None = None,
    fetched_at: datetime | None = None,
) -> TransformedDataset:
    """Ingest RSS/Atom feeds as `publication` entities and link mentions to known entities."""
    if not feed_urls:
        return TransformedDataset(
            entities=empty_frame(ENTITY_SCHEMA),
            connections=empty_frame(CONNECTION_SCHEMA),
            sources=empty_frame(SOURCE_SCHEMA),
            catalog=empty_frame(CATALOG_SCHEMA),
        )

    policy = retry_policy or RetryPolicy(max_attempts=3, base_delay_seconds=1.0)
    owns_client = http_client is None
    client = http_client or httpx.AsyncClient(
        timeout=fetch_config.timeout_seconds,
        headers={"User-Agent": fetch_config.user_agent},
        follow_redirects=True,
    )
    engine = PublicationEngine(fetched_at=fetched_at)

    # Inverted 4-char prefix bucket index for O(article_tokens) matching across 100k+ entities
    # while supporting Polish/Slavic inflection stems (e.g. "Jarosława Kaczyńskiego",
    # "Władysława Kosiniaka-Kamysza", "Rafała Trzaskowskiego").
    prefix_buckets: dict[
        str, list[tuple[str, str | None, re.Pattern[str] | None, str, str]]
    ] = {}
    for (etype, raw_norm), eid in (known_by_name or {}).items():
        norm_name = _fold_latin_text(raw_norm)
        if etype in {"person", "organization", "event"} and len(norm_name) >= 6:
            if etype == "person" and " " not in norm_name:
                continue
            parts = norm_name.split()
            if not parts or len(parts[0]) < 4:
                continue
            bucket_key = parts[0][:4]
            last_stem: str | None = None
            stem_re: re.Pattern[str] | None = None
            if etype == "person" and len(parts) in (2, 3) and len(parts[-1]) >= 5:
                first_stem = parts[0][: max(4, len(parts[0]) - 2)]
                last_stem = parts[-1][: max(5, len(parts[-1]) - 2)]
                if len(parts) == 2:
                    stem_re = re.compile(
                        rf"\b{re.escape(first_stem)}[a-z]{{0,5}}\s+{re.escape(last_stem)}[a-z]{{0,6}}\b"
                    )
                else:
                    mid_stem = parts[1][: max(4, len(parts[1]) - 2)]
                    stem_re = re.compile(
                        rf"\b{re.escape(first_stem)}[a-z]{{0,5}}\s+{re.escape(mid_stem)}[a-z]{{0,5}}\s+{re.escape(last_stem)}[a-z]{{0,6}}\b"
                    )
            prefix_buckets.setdefault(bucket_key, []).append(
                (norm_name, last_stem, stem_re, eid, etype)
            )

    try:
        sem = asyncio.Semaphore(6)

        async def _get_feed(url: str) -> list[RssItem]:
            async with sem:

                async def _fetch() -> str:
                    resp = await client.get(url)
                    resp.raise_for_status()
                    return resp.text

                try:
                    xml_text = await retry_async(
                        _fetch,
                        policy=policy,
                        retry_on=(httpx.HTTPError, httpx.TimeoutException),
                    )
                    return parse_feed_xml(
                        xml_text, feed_url=url, max_items=max_items_per_feed
                    )
                except (httpx.HTTPError, httpx.TimeoutException):
                    return []

        feed_batches = await asyncio.gather(*(_get_feed(u) for u in feed_urls))

        for items in feed_batches:
            for item in items:
                pub_geo = PUBLISHER_COUNTRIES.get(item.publisher)
                pub_id = engine.register_publication(
                    url=item.url,
                    title=item.title,
                    published_at=item.published_at,
                    source_updated_at=item.updated_at,
                    description=item.description,
                    publisher=item.publisher,
                    source_name="rss_feed",
                    country_code=pub_geo[0] if pub_geo else None,
                    country_name=pub_geo[1] if pub_geo else None,
                )
                if not pub_id:
                    continue

                raw_text = f"{item.title} {item.description or ''}"
                haystack = _fold_latin_text(raw_text)
                haystack_padded = f" {haystack} "
                article_prefixes = {
                    tok[:4] for tok in haystack.split() if len(tok) >= 4
                }
                matched_ids: set[str] = set()
                for prefix in article_prefixes:
                    candidates = prefix_buckets.get(prefix)
                    if not candidates:
                        continue
                    for norm_name, last_stem, stem_re, eid, etype in candidates:
                        if eid in matched_ids:
                            continue
                        is_match = f" {norm_name} " in haystack_padded or (
                            stem_re is not None
                            and last_stem is not None
                            and last_stem in haystack
                            and stem_re.search(haystack) is not None
                        )
                        if is_match:
                            matched_ids.add(eid)
                            engine.link_mention(
                                publication_id=pub_id,
                                target_id=eid,
                                target_type=etype,
                                description=f"Mentioned in {item.publisher}",
                                source_url=item.url,
                                source_name="rss_feed",
                                published_at=item.published_at,
                                source_updated_at=item.updated_at,
                            )
                            if len(matched_ids) >= 12:
                                break
                    if len(matched_ids) >= 12:
                        break
    finally:
        if owns_client:
            await client.aclose()

    return engine.to_dataset()
