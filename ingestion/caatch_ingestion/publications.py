"""Publication Engine: URL canonicalization, outlet normalization, mention linking & RSS ingestion.

Turns news articles, posts, press releases, and external citations into first-class
`publication` entities connected to Events, People, Organizations, and Places via
`Publication —MENTIONS→ <Entity>` edges.
"""

import asyncio
import email.utils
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
from caatch_ingestion.text_utils import clean_display_text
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
    # Poland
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
    "Wirtualna Polska": ("PL", "Poland"),
    "Wprost": ("PL", "Poland"),
    "Bankier.pl": ("PL", "Poland"),
    "Business Insider Polska": ("PL", "Poland"),
    "Money.pl": ("PL", "Poland"),
    "Sejm RP": ("PL", "Poland"),
    # EU Institutions & Pan-European (Brussels)
    "European Parliament": ("BE", "Belgium"),
    "Council of the EU": ("BE", "Belgium"),
    "European Commission": ("BE", "Belgium"),
    "Politico Europe": ("BE", "Belgium"),
    "Euractiv": ("BE", "Belgium"),
    "EUobserver": ("BE", "Belgium"),
    "European Interest": ("BE", "Belgium"),
    "VRT NWS": ("BE", "Belgium"),
    # Germany, Austria & Switzerland
    "Deutsche Welle": ("DE", "Germany"),
    "Tagesschau": ("DE", "Germany"),
    "Der Spiegel": ("DE", "Germany"),
    "Die Zeit": ("DE", "Germany"),
    "FAZ": ("DE", "Germany"),
    "Der Standard": ("AT", "Austria"),
    "SRF": ("CH", "Switzerland"),
    "NZZ": ("CH", "Switzerland"),
    # France
    "Euronews": ("FR", "France"),
    "France 24": ("FR", "France"),
    "Le Monde": ("FR", "France"),
    "Le Figaro": ("FR", "France"),
    "Franceinfo": ("FR", "France"),
    # Italy & Iberia
    "ANSA": ("IT", "Italy"),
    "La Repubblica": ("IT", "Italy"),
    "Corriere della Sera": ("IT", "Italy"),
    "El País": ("ES", "Spain"),
    "El Mundo": ("ES", "Spain"),
    "Observador": ("PT", "Portugal"),
    # Benelux, Nordics, Baltics & Ireland
    "NOS": ("NL", "Netherlands"),
    "LRT": ("LT", "Lithuania"),
    "ERR": ("EE", "Estonia"),
    "LSM": ("LV", "Latvia"),
    "SVT": ("SE", "Sweden"),
    "DR": ("DK", "Denmark"),
    "Yle": ("FI", "Finland"),
    "NRK": ("NO", "Norway"),
    "RTÉ": ("IE", "Ireland"),
    # Central & Eastern Europe
    "ČT24": ("CZ", "Czechia"),
    "Denník N": ("SK", "Slovakia"),
    "SME": ("SK", "Slovakia"),
    "Telex": ("HU", "Hungary"),
    "Hungary Today": ("HU", "Hungary"),
    "Digi24": ("RO", "Romania"),
    "Romania Insider": ("RO", "Romania"),
    "Ukrinform": ("UA", "Ukraine"),
    "Ukrainska Pravda": ("UA", "Ukraine"),
    # UK, Ukraine & US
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


# Curated unambiguous political leader surname & multilingual inflection aliases.
# Each entry maps canonical folded person name(s) (checked against `known_by_name`)
# to a precompiled regex tested on folded lowercase ASCII article text.
# Common words/surnames that collide across European languages (e.g. "duda" = doubt in ES,
# "rubio" = blond in ES, "fico" = fig in IT, "braun" = brown in DE) are intentionally omitted.
_LEADER_SURNAME_ALIASES: tuple[tuple[tuple[str, ...], re.Pattern[str]], ...] = (
    # Poland
    (("donald tusk",), re.compile(r"\btusk(?:a|owi|iem|u)?\b")),
    (("karol nawrocki",), re.compile(r"\bnawrock[a-z]{1,4}\b")),
    (("jaroslaw kaczynski",), re.compile(r"\bkaczynsk[a-z]{1,4}\b")),
    (("radoslaw sikorski",), re.compile(r"\bsikorsk[a-z]{1,4}\b")),
    (("rafal trzaskowski",), re.compile(r"\btrzaskowsk[a-z]{1,4}\b")),
    (("szymon holownia",), re.compile(r"\bholowni[a-z]{0,3}\b")),
    (("mateusz morawiecki",), re.compile(r"\bmorawieck[a-z]{1,4}\b")),
    (("slawomir mentzen",), re.compile(r"\bmentzen[a-z]{0,4}\b")),
    (
        ("wladyslaw kosiniak kamysz",),
        re.compile(r"\bkosiniak[a-z]{0,4}\s+kamysz[a-z]{0,4}\b"),
    ),
    (("wlodzimierz czarzasty",), re.compile(r"\bczarzast[a-z]{1,4}\b")),
    (("krzysztof bosak",), re.compile(r"\bbosak(?:a|owi|iem|u)?\b")),
    (("adrian zandberg",), re.compile(r"\bzandberg[a-z]{0,4}\b")),
    (("magdalena biejat",), re.compile(r"\bbiejat\b")),
    (("mariusz blaszczak",), re.compile(r"\bblaszczak[a-z]{0,4}\b")),
    (("przemyslaw czarnek",), re.compile(r"\bczarnk[a-z]{1,4}\b|\bczarnek\b")),
    (("zbigniew ziobro",), re.compile(r"\bziobr[a-z]{1,4}\b")),
    (("adam bodnar",), re.compile(r"\bbodnar(?:a|owi|em|ze)?\b")),
    (("tomasz siemoniak",), re.compile(r"\bsiemoniak[a-z]{0,4}\b")),
    (("marcin kierwinski",), re.compile(r"\bkierwinsk[a-z]{1,4}\b")),
    (("jacek sasin",), re.compile(r"\bsasin(?:a|owi|em|ie)?\b")),
    (("beata szydlo",), re.compile(r"\bszydl[a-z]{1,3}\b")),
    (("roman giertych",), re.compile(r"\bgiertych[a-z]{0,4}\b")),
    (("krzysztof gawkowski",), re.compile(r"\bgawkowsk[a-z]{1,4}\b")),
    (("katarzyna pelczynska nalecz",), re.compile(r"\bpelczynsk[a-z]{1,4}\b")),
    # EU, NATO & European leaders
    (("ursula von der leyen",), re.compile(r"\bvon\s+der\s+leyen\b")),
    (("kaja kallas",), re.compile(r"\bkallas\b")),
    (("mark rutte",), re.compile(r"\brutte(?:go|mu|m)?\b")),
    (("roberta metsola",), re.compile(r"\bmetsol[a-z]{1,3}\b")),
    (("emmanuel macron",), re.compile(r"\bmacron[a-z]{0,4}\b")),
    (("friedrich merz",), re.compile(r"\bmerz(?:a|owi|em|u)?\b")),
    (("olaf scholz",), re.compile(r"\bscholz[a-z]{0,4}\b")),
    (("boris pistorius",), re.compile(r"\bpistorius[a-z]{0,4}\b")),
    (("giorgia meloni",), re.compile(r"\bmeloni\b")),
    (("matteo salvini",), re.compile(r"\bsalvini[a-z]{0,3}\b")),
    (("antonio tajani",), re.compile(r"\btajani\b")),
    (("keir starmer",), re.compile(r"\bstarmer[a-z]{0,4}\b")),
    (
        ("volodymyr zelenskyy", "volodymyr zelensky"),
        re.compile(
            r"\bzelensk[a-z]{1,4}\b|\bselenskyj[a-z]{0,2}\b|\bzelenski[a-z]{0,4}\b"
        ),
    ),
    (("vladimir putin",), re.compile(r"\bputin(?:a|owi|em|ie|s)?\b")),
    (("viktor orban",), re.compile(r"\borban(?:a|owi|em|ie|s)?\b")),
    (("marine le pen",), re.compile(r"\ble\s+pen\b")),
    (("jordan bardella",), re.compile(r"\bbardell[a-z]{1,3}\b")),
    (("geert wilders",), re.compile(r"\bwilders[a-z]{0,4}\b")),
    (("andrej babis",), re.compile(r"\bbabis[a-z]{0,4}\b")),
    (("ulf kristersson",), re.compile(r"\bkristersson[a-z]{0,3}\b")),
    (("mette frederiksen",), re.compile(r"\bfrederiksen[a-z]{0,3}\b")),
    (("alexander stubb",), re.compile(r"\bstubb[a-z]{0,3}\b")),
    (("kyriakos mitsotakis",), re.compile(r"\bmitsotakis[a-z]{0,3}\b")),
    (("gitanas nauseda",), re.compile(r"\bnaused[a-z]{1,3}\b")),
    (("bart de wever",), re.compile(r"\bde\s+wever\b")),
    (("dick schoof",), re.compile(r"\bschoof\b")),
    (("petr pavel",), re.compile(r"\bpetr\s+pavel\b|\bpetra\s+pavla\b")),
    # US leaders frequently covered in European press
    (("donald trump",), re.compile(r"\btrump(?:a|owi|em|ie|s)?\b")),
    (
        ("jd vance", "j d vance"),
        re.compile(r"\bj\s+d\s+vance[a-z]{0,3}\b|\bjd\s+vance[a-z]{0,3}\b"),
    ),
)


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
    "euobserver.com": "EUobserver",
    "europeaninterest.eu": "European Interest",
    "dw.com": "Deutsche Welle",
    "tagesschau.de": "Tagesschau",
    "spiegel.de": "Der Spiegel",
    "zeit.de": "Die Zeit",
    "faz.net": "FAZ",
    "france24.com": "France 24",
    "lemonde.fr": "Le Monde",
    "lefigaro.fr": "Le Figaro",
    "francetvinfo.fr": "Franceinfo",
    "franceinfo.fr": "Franceinfo",
    "ansa.it": "ANSA",
    "repubblica.it": "La Repubblica",
    "corriere.it": "Corriere della Sera",
    "corriereobjects.it": "Corriere della Sera",
    "elpais.com": "El País",
    "elmundo.es": "El Mundo",
    "uecdn.es": "El Mundo",
    "nos.nl": "NOS",
    "vrt.be": "VRT NWS",
    "lrt.lt": "LRT",
    "err.ee": "ERR",
    "lsm.lv": "LSM",
    "svt.se": "SVT",
    "dr.dk": "DR",
    "yle.fi": "Yle",
    "nrk.no": "NRK",
    "rte.ie": "RTÉ",
    "derstandard.at": "Der Standard",
    "srf.ch": "SRF",
    "nzz.ch": "NZZ",
    "ceskatelevize.cz": "ČT24",
    "dennikn.sk": "Denník N",
    "sme.sk": "SME",
    "telex.hu": "Telex",
    "hungarytoday.hu": "Hungary Today",
    "digi24.ro": "Digi24",
    "romania-insider.com": "Romania Insider",
    "observador.pt": "Observador",
    "ukrinform.net": "Ukrinform",
    "pravda.com.ua": "Ukrainska Pravda",
    "businessinsider.com.pl": "Business Insider Polska",
    "money.pl": "Money.pl",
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
    "wp.pl": "Wirtualna Polska",
    "wprost.pl": "Wprost",
    "bankier.pl": "Bankier.pl",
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
    cleaned = clean_display_text(raw, max_len=max_len)
    return cleaned or None


_BYLINE_PREFIX_RE = re.compile(
    r"^(?:by|autor(?:zy)?|oprac(?:owanie)?|tekst|redakcja|fot\.?|foto|"
    r"source|[zź]r[oó]d[lł]o|von|par|por|di|door|af|av)\s*[:\-–—]?\s+",
    re.IGNORECASE,
)
_EMAIL_WITH_PAREN_NAME_RE = re.compile(r"[^\s@]+@[^\s@]+\s*\(([^()]{3,80})\)")
_EMAIL_RE = re.compile(r"\b[^\s@]+@[^\s@]+\.[^\s@]+\b")
_PAREN_NOISE_RE = re.compile(r"\([^)]{1,60}\)")
_BYLINE_SPLIT_RE = re.compile(
    r"\s*(?:,|;|/|&|\band\b|\bi\b|\boraz\b|\bund\b|\bet\b|\by\b|\be\b)\s*",
    re.IGNORECASE,
)
_NON_JOURNALIST_NAMES: frozenset[str] = frozenset(
    {
        "redakcja",
        "zespol",
        "pap",
        "reuters",
        "afp",
        "ap",
        "dpa",
        "efe",
        "ansa",
        "associated press",
        "staff",
        "editorial",
        "newsroom",
        "admin",
        "administrator",
        "correspondent",
        "desk",
        "editor",
        "editors",
        "team",
        "press",
        "news",
        "web",
        "online",
        "bbc",
        "cnn",
        "tvn24",
        "onet",
        "interia",
        "polsat news",
        "rmf24",
        "gazeta wyborcza",
        "rzeczpospolita",
        "wirtualna polska",
        "deutsche welle",
        "euronews",
        "france 24",
        "le monde",
        "the guardian",
        "politico",
        "euractiv",
        "tagesschau",
        "der spiegel",
        "die zeit",
        "el pais",
        "la repubblica",
        "corriere della sera",
        "ukrinform",
    }
)


def extract_journalist_names(
    raw_author: str | None, *, publisher: str | None = None
) -> list[str]:
    """Extract clean human journalist names from RSS/Atom bylines, filtering desks/agencies."""
    cleaned = clean_display_text(raw_author, max_len=240)
    if not cleaned:
        return []

    # RSS <author> often uses RFC-2822 format: `email@example.com (Jan Kowalski)`
    paren_match = _EMAIL_WITH_PAREN_NAME_RE.search(cleaned)
    if paren_match:
        cleaned = paren_match.group(1).strip()
    else:
        cleaned = _EMAIL_RE.sub("", cleaned)
        cleaned = _PAREN_NOISE_RE.sub("", cleaned)

    cleaned = _BYLINE_PREFIX_RE.sub("", cleaned).strip(" ,;|-–—")
    if not cleaned or "http://" in cleaned.lower() or "https://" in cleaned.lower():
        return []

    pub_folded = _fold_latin_text(publisher) if publisher else ""
    results: list[str] = []
    seen: set[str] = set()
    for part in _BYLINE_SPLIT_RE.split(cleaned):
        candidate = _BYLINE_PREFIX_RE.sub("", part).strip(" .,:;|-–—\"'")
        if not candidate or len(candidate) < 5 or len(candidate) > 64:
            continue
        if any(ch.isdigit() for ch in candidate):
            continue
        words = candidate.split()
        if not (2 <= len(words) <= 4):
            continue
        if any(len(w.strip(".-'")) < 2 for w in words):
            continue
        folded = _fold_latin_text(candidate)
        if not folded or folded in _NON_JOURNALIST_NAMES:
            continue
        if pub_folded and (folded == pub_folded or pub_folded in folded):
            continue
        if any(
            bad in folded.split()
            for bad in (
                "redakcja",
                "newsroom",
                "editorial",
                "staff",
                "desk",
                "agency",
                "press",
                "team",
                "service",
                "bureau",
                "polska",
                "poland",
                "news",
                "media",
            )
        ):
            continue
        if folded not in seen:
            seen.add(folded)
            results.append(candidate)
    return results


class PublicationEngine:
    """In-memory batch builder turning article/post URLs into `publication` entities + MENTIONS."""

    def __init__(self, *, fetched_at: datetime | None = None) -> None:
        self._now = fetched_at or datetime.now(UTC)
        self._now_naive = self._now.replace(tzinfo=None)
        self._ingest_date = self._now.date()
        self._pub_ids_by_url: dict[str, str] = {}
        self._event_ids_by_url: dict[str, str] = {}
        self._journalist_ids_by_key: dict[str, str] = {}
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

    def register_rss_event(
        self,
        *,
        url: str,
        title: str,
        published_at: datetime | None = None,
        source_updated_at: datetime | None = None,
        description: str | None = None,
        publisher: str | None = None,
        source_name: str = "rss_feed",
        country_code: str | None = None,
        country_name: str | None = None,
    ) -> str | None:
        """Promote a person-linked RSS news story into a first-class `event` entity."""
        canon_url = canonicalize_url(url)
        if not canon_url or not canon_url.startswith(("http://", "https://")):
            return None

        if canon_url in self._event_ids_by_url:
            return self._event_ids_by_url[canon_url]

        event_key = f"rss_event:{canon_url}"
        ev_id = entity_uuid("event", event_key)
        self._event_ids_by_url[canon_url] = ev_id

        outlet = publisher or resolve_publisher(canon_url)
        clean_title = _strip_html(title, max_len=220) or f"{outlet} news event"
        clean_desc = _strip_html(description, max_len=360) or f"Reported by {outlet}"
        pub_dt = published_at.replace(tzinfo=None) if published_at else None
        upd_dt = source_updated_at.replace(tzinfo=None) if source_updated_at else None
        occurred_dt = pub_dt or self._now_naive
        # Guard against malformed future timestamps in upstream feeds
        if (occurred_dt - self._now_naive).total_seconds() > 86400:
            occurred_dt = self._now_naive

        self.entity_records.append(
            {
                "id": ev_id,
                "entity_type": "event",
                "external_id": f"rss_event:{ev_id[:12]}",
                "name": clean_title,
                "description": clean_desc,
                "url": canon_url,
                "publisher": outlet,
                "country_code": country_code,
                "country_name": country_name,
                "region": None,
                "city": None,
                "latitude": None,
                "longitude": None,
                "place_kind": None,
                "occurred_at": occurred_dt,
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
                "id": source_uuid("event", ev_id, source_name, canon_url),
                "target_type": "event",
                "target_id": ev_id,
                "source_name": source_name,
                "external_id": f"rss_event:{ev_id[:12]}",
                "url": canon_url,
                "title": f"{outlet}: {clean_title[:120]}",
                "revision_id": None,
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
                "external_id": event_key,
                "entity_id": ev_id,
                "entity_type": "event",
                "revision_id": None,
                "upstream_modified": effective_mod.isoformat()
                if effective_mod is not None
                else None,
                "content_hash": content_hash(
                    {"id": ev_id, "url": canon_url, "title": clean_title}
                ),
                "last_fetched_at": self._now,
                "status": "active",
            }
        )
        return ev_id

    def link_person_event(
        self,
        *,
        person_id: str,
        event_id: str,
        description: str = "Involved in event",
        source_url: str | None = None,
        source_name: str = "rss_feed",
        published_at: datetime | None = None,
        source_updated_at: datetime | None = None,
    ) -> str | None:
        """Create a validated `Person —ATTENDED→ Event` connection with provenance."""
        if not is_allowed_connection("person", "ATTENDED", "event"):
            return None
        if person_id == event_id:
            return None
        cid = connection_uuid(person_id, event_id, "ATTENDED", None, None)
        self.connection_records.append(
            {
                "id": cid,
                "source_id": person_id,
                "target_id": event_id,
                "label": "ATTENDED",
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
                    "revision_id": None,
                    "published_at": pub_dt,
                    "source_updated_at": upd_dt,
                    "fetched_at": self._now,
                    "ingest_date": self._ingest_date,
                }
            )
        return cid

    def register_journalist(
        self,
        *,
        name: str,
        publisher: str | None = None,
        country_code: str | None = None,
        country_name: str | None = None,
        source_url: str | None = None,
        source_name: str = "rss_feed",
        published_at: datetime | None = None,
        existing_person_id: str | None = None,
    ) -> str | None:
        """Register a journalist as a `person` entity (`is_journalist=True`) ready for classification."""
        clean_name = clean_display_text(name, max_len=80)
        if not clean_name:
            return None
        key = _fold_latin_text(clean_name)
        if not key:
            return None

        if key in self._journalist_ids_by_key:
            return self._journalist_ids_by_key[key]

        ext_id = f"journalist:{key.replace(' ', '_')[:64]}"
        jid = existing_person_id or entity_uuid("person", ext_id)
        self._journalist_ids_by_key[key] = jid

        outlet = publisher.strip() if publisher else None
        desc = f"Journalist at {outlet}." if outlet else "Journalist."
        self.entity_records.append(
            {
                "id": jid,
                "entity_type": "person",
                "external_id": ext_id,
                "name": clean_name,
                "description": desc,
                "url": None,
                "publisher": outlet,
                "country_code": country_code,
                "country_name": country_name,
                "region": None,
                "city": None,
                "latitude": None,
                "longitude": None,
                "place_kind": None,
                "occurred_at": None,
                "ended_at": None,
                "published_at": None,
                "source_updated_at": None,
                "ingested_at": self._now_naive,
                "is_journalist": True,
                "updated_at": self._now,
                "ingest_date": self._ingest_date,
            }
        )
        if source_url:
            canon = canonicalize_url(source_url)
            pub_dt = published_at.replace(tzinfo=None) if published_at else None
            self.source_records.append(
                {
                    "id": source_uuid("person", jid, source_name, canon),
                    "target_type": "person",
                    "target_id": jid,
                    "source_name": source_name,
                    "external_id": ext_id,
                    "url": canon,
                    "title": f"{outlet or 'Byline'}: {clean_name}",
                    "revision_id": None,
                    "published_at": pub_dt,
                    "source_updated_at": None,
                    "fetched_at": self._now,
                    "ingest_date": self._ingest_date,
                }
            )
        return jid

    def link_author(
        self,
        *,
        journalist_id: str,
        publication_id: str,
        description: str = "Author",
        source_url: str | None = None,
        source_name: str = "rss_feed",
        published_at: datetime | None = None,
    ) -> str | None:
        """Create a zero-weight `Person (journalist) —AUTHORED→ Publication` attribution edge."""
        if not is_allowed_connection("person", "AUTHORED", "publication"):
            return None
        if journalist_id == publication_id:
            return None
        cid = connection_uuid(journalist_id, publication_id, "AUTHORED", None, None)
        self.connection_records.append(
            {
                "id": cid,
                "source_id": journalist_id,
                "target_id": publication_id,
                "label": "AUTHORED",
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
            self.source_records.append(
                {
                    "id": source_uuid("connection", cid, source_name, canon),
                    "target_type": "connection",
                    "target_id": cid,
                    "source_name": source_name,
                    "external_id": canon[:80],
                    "url": canon,
                    "title": f"{resolve_publisher(canon)}: {description}",
                    "revision_id": None,
                    "published_at": pub_dt,
                    "source_updated_at": None,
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
    authors: tuple[str, ...] = ()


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
            item_publisher = resolve_publisher(link) or pub_label
            raw_authors = [
                el.text
                for el in (
                    *node.findall("dc:creator", namespaces=ns_rss),
                    *node.findall("author"),
                    *node.findall("atom:author/atom:name", namespaces=ns_rss),
                )
                if el.text
            ]
            parsed_authors: list[str] = []
            for raw_a in raw_authors:
                for clean_a in extract_journalist_names(
                    raw_a, publisher=item_publisher
                ):
                    if clean_a not in parsed_authors:
                        parsed_authors.append(clean_a)
            items.append(
                RssItem(
                    title=title,
                    url=link,
                    description=desc,
                    published_at=pub_dt,
                    publisher=item_publisher,
                    updated_at=upd_dt,
                    authors=tuple(parsed_authors[:4]),
                )
            )
        return items

    # Atom: <feed xmlns="..."><entry>
    ns = {
        "atom": "http://www.w3.org/2005/Atom",
        "dc": "http://purl.org/dc/elements/1.1/",
    }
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
        entry_publisher = resolve_publisher(link) or default_publisher
        raw_entry_authors = [
            el.text
            for el in (
                *entry.findall("atom:author/atom:name", ns),
                *entry.findall("author/name"),
                *entry.findall("dc:creator", ns),
            )
            if el.text
        ]
        parsed_entry_authors: list[str] = []
        for raw_a in raw_entry_authors:
            for clean_a in extract_journalist_names(raw_a, publisher=entry_publisher):
                if clean_a not in parsed_entry_authors:
                    parsed_entry_authors.append(clean_a)
        items.append(
            RssItem(
                title=title,
                url=link,
                description=summary,
                published_at=pub_dt,
                publisher=entry_publisher,
                updated_at=upd_dt,
                authors=tuple(parsed_entry_authors[:4]),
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
    create_events: bool = False,
) -> TransformedDataset:
    """Ingest RSS/Atom feeds as `publication` entities and link mentions to known entities.

    When `create_events=True`, any RSS article that links to at least one known `person`
    is also promoted to a first-class `event` entity connected via `person -[ATTENDED]-> event`
    and `publication -[MENTIONS]-> event`, making regional press coverage immediately visible
    in People Feed cards, Person Events tabs, and Event Details pages.
    """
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
    folded_person_ids: dict[str, str] = {}
    for (etype, raw_norm), eid in (known_by_name or {}).items():
        norm_name = _fold_latin_text(raw_norm)
        if etype == "person" and norm_name:
            folded_person_ids.setdefault(norm_name, eid)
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

    # Activate curated multilingual leader surname aliases only for people in `known_by_name`
    active_surname_aliases: list[tuple[re.Pattern[str], str]] = []
    for canonical_names, alias_re in _LEADER_SURNAME_ALIASES:
        for cname in canonical_names:
            matched_pid = folded_person_ids.get(cname)
            if matched_pid:
                active_surname_aliases.append((alias_re, matched_pid))
                break

    try:
        sem = asyncio.Semaphore(12)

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

                # Register article journalists (byline authors) and link via zero-weight AUTHORED
                for author_name in item.authors:
                    folded_author = _fold_latin_text(author_name)
                    jid = engine.register_journalist(
                        name=author_name,
                        publisher=item.publisher,
                        country_code=pub_geo[0] if pub_geo else None,
                        country_name=pub_geo[1] if pub_geo else None,
                        source_url=item.url,
                        source_name="rss_feed",
                        published_at=item.published_at,
                        existing_person_id=folded_person_ids.get(folded_author),
                    )
                    if jid:
                        engine.link_author(
                            journalist_id=jid,
                            publication_id=pub_id,
                            description=f"Author at {item.publisher}",
                            source_url=item.url,
                            source_name="rss_feed",
                            published_at=item.published_at,
                        )

                raw_text = f"{item.title} {item.description or ''}"
                haystack = _fold_latin_text(raw_text)
                haystack_padded = f" {haystack} "
                article_prefixes = {
                    tok[:4] for tok in haystack.split() if len(tok) >= 4
                }
                matched_ids: set[str] = set()
                matched_person_ids: list[str] = []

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
                            if etype == "person":
                                matched_person_ids.append(eid)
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

                # Multilingual leader surname/inflection pass (handles headlines like
                # "Tusk i Sikorski o bezpieczeństwie", "Merz trifft Meloni", "Selenskyj warnt NATO")
                if len(matched_ids) < 12 and active_surname_aliases:
                    for alias_re, pid in active_surname_aliases:
                        if pid in matched_ids:
                            continue
                        if alias_re.search(haystack) is not None:
                            matched_ids.add(pid)
                            matched_person_ids.append(pid)
                            engine.link_mention(
                                publication_id=pub_id,
                                target_id=pid,
                                target_type="person",
                                description=f"Mentioned in {item.publisher}",
                                source_url=item.url,
                                source_name="rss_feed",
                                published_at=item.published_at,
                                source_updated_at=item.updated_at,
                            )
                            if len(matched_ids) >= 12:
                                break

                if create_events and matched_person_ids:
                    ev_id = engine.register_rss_event(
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
                    if ev_id:
                        engine.link_mention(
                            publication_id=pub_id,
                            target_id=ev_id,
                            target_type="event",
                            description=f"Reported by {item.publisher}",
                            source_url=item.url,
                            source_name="rss_feed",
                            published_at=item.published_at,
                            source_updated_at=item.updated_at,
                        )
                        for pid in matched_person_ids:
                            engine.link_person_event(
                                person_id=pid,
                                event_id=ev_id,
                                description=f"Reported by {item.publisher}",
                                source_url=item.url,
                                source_name="rss_feed",
                                published_at=item.published_at,
                                source_updated_at=item.updated_at,
                            )
    finally:
        if owns_client:
            await client.aclose()

    return engine.to_dataset()
