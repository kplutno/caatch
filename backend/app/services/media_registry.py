"""Curated Media Outlet Credibility & Political Leaning Registry + Publication Enrichment.

Provides:
- A transparent, moderator-overridable starter registry of ~60 Polish, European, US,
  and international news outlets with political leaning (`left`..`right`) and
  factual reliability (`0.0`..`1.0`).
- Domain + publisher-alias resolver for mapping raw URLs and publisher strings to
  canonical `MediaOutlet` rows.
- Batched enrichment helper that tags `Publication` entities with `media_leaning`
  and `media_reliability` so link-weighting and quality pipelines can incorporate
  source quality and cross-spectrum corroboration.
"""

from dataclasses import dataclass
from datetime import UTC, datetime
from urllib.parse import urlparse

from sqlalchemy import select as sa_select
from sqlalchemy import text
from sqlmodel import col, select
from sqlmodel.ext.asyncio.session import AsyncSession

from app.models.entity import Entity, EntityType
from app.models.media import MediaOutlet, PoliticalLeaning, ReliabilityTier


@dataclass(frozen=True)
class MediaOutletSeed:
    domain: str
    name: str
    aliases: tuple[str, ...]
    country_code: str
    leaning: PoliticalLeaning
    leaning_score: float
    tier: ReliabilityTier
    reliability_score: float
    is_state_media: bool = False
    notes: str = ""


# Transparent starter ratings grounded in widely cited media factuality/bias frameworks
# (MBFC / Ad Fontes / AllSides / Polish press classifications). Moderators can override
# any outlet via `/admin` (setting `human_verified=True`, which seed refreshes preserve).
STARTER_MEDIA_OUTLETS: tuple[MediaOutletSeed, ...] = (
    # --- Global Wire Agencies & High-Factuality Center ---
    MediaOutletSeed(
        "reuters.com",
        "Reuters",
        ("reuters",),
        "GB",
        PoliticalLeaning.CENTER,
        0.0,
        ReliabilityTier.HIGH,
        0.96,
        notes="International wire service",
    ),
    MediaOutletSeed(
        "apnews.com",
        "Associated Press",
        ("ap", "associated press"),
        "US",
        PoliticalLeaning.CENTER,
        0.0,
        ReliabilityTier.HIGH,
        0.96,
        notes="Non-profit global wire agency",
    ),
    MediaOutletSeed(
        "afp.com",
        "AFP",
        ("afp", "afp via france 24", "france-presse"),
        "FR",
        PoliticalLeaning.CENTER,
        0.0,
        ReliabilityTier.HIGH,
        0.95,
        notes="Agence France-Presse wire agency",
    ),
    MediaOutletSeed(
        "bbc.com",
        "BBC News",
        ("bbc", "bbc news", "bbc.co.uk"),
        "GB",
        PoliticalLeaning.CENTER,
        -0.1,
        ReliabilityTier.HIGH,
        0.90,
        notes="UK public service broadcaster",
    ),
    MediaOutletSeed(
        "dw.com",
        "Deutsche Welle",
        ("dw", "deutsche welle"),
        "DE",
        PoliticalLeaning.CENTER,
        -0.1,
        ReliabilityTier.HIGH,
        0.89,
        notes="German international public broadcaster",
    ),
    MediaOutletSeed(
        "euronews.com",
        "Euronews",
        ("euronews",),
        "FR",
        PoliticalLeaning.CENTER,
        0.0,
        ReliabilityTier.HIGH,
        0.85,
        notes="Pan-European news network",
    ),
    MediaOutletSeed(
        "france24.com",
        "France 24",
        ("france 24", "france24"),
        "FR",
        PoliticalLeaning.CENTER,
        -0.1,
        ReliabilityTier.HIGH,
        0.88,
        notes="French international public broadcaster",
    ),
    MediaOutletSeed(
        "ft.com",
        "Financial Times",
        ("financial times", "ft"),
        "GB",
        PoliticalLeaning.CENTER,
        0.1,
        ReliabilityTier.HIGH,
        0.92,
    ),
    MediaOutletSeed(
        "politico.eu",
        "Politico Europe",
        ("politico europe", "politico.eu"),
        "BE",
        PoliticalLeaning.CENTER,
        -0.1,
        ReliabilityTier.HIGH,
        0.88,
    ),
    MediaOutletSeed(
        "politico.com",
        "Politico",
        ("politico",),
        "US",
        PoliticalLeaning.CENTER_LEFT,
        -0.25,
        ReliabilityTier.HIGH,
        0.86,
    ),
    MediaOutletSeed(
        "euractiv.com",
        "Euractiv",
        ("euractiv",),
        "BE",
        PoliticalLeaning.CENTER,
        -0.05,
        ReliabilityTier.HIGH,
        0.85,
    ),
    MediaOutletSeed(
        "euobserver.com",
        "EUobserver",
        ("euobserver",),
        "BE",
        PoliticalLeaning.CENTER_LEFT,
        -0.20,
        ReliabilityTier.HIGH,
        0.86,
        notes="Independent Brussels-based EU affairs newsroom",
    ),
    MediaOutletSeed(
        "europeaninterest.eu",
        "European Interest",
        ("european interest",),
        "BE",
        PoliticalLeaning.CENTER,
        0.0,
        ReliabilityTier.MEDIUM,
        0.78,
        notes="Pan-European EU policy news portal",
    ),
    MediaOutletSeed(
        "cbc.ca",
        "CBC News",
        ("cbc", "cbc news"),
        "CA",
        PoliticalLeaning.CENTER_LEFT,
        -0.25,
        ReliabilityTier.HIGH,
        0.88,
    ),
    MediaOutletSeed(
        "irishtimes.com",
        "The Irish Times",
        ("irish times", "the irish times"),
        "IE",
        PoliticalLeaning.CENTER_LEFT,
        -0.2,
        ReliabilityTier.HIGH,
        0.87,
    ),
    MediaOutletSeed(
        "timesofisrael.com",
        "The Times of Israel",
        ("the times of israel", "times of israel"),
        "IL",
        PoliticalLeaning.CENTER,
        0.05,
        ReliabilityTier.HIGH,
        0.84,
    ),
    MediaOutletSeed(
        "kyivpost.com",
        "Kyiv Post",
        ("kyiv post",),
        "UA",
        PoliticalLeaning.CENTER,
        0.0,
        ReliabilityTier.HIGH,
        0.82,
    ),
    MediaOutletSeed(
        "cnbc.com",
        "CNBC",
        ("cnbc",),
        "US",
        PoliticalLeaning.CENTER,
        0.0,
        ReliabilityTier.HIGH,
        0.84,
    ),
    MediaOutletSeed(
        "nbcnews.com",
        "NBC News",
        ("nbc news", "nbc"),
        "US",
        PoliticalLeaning.CENTER_LEFT,
        -0.35,
        ReliabilityTier.HIGH,
        0.83,
    ),
    # --- Major Polish Media (Full Left / Center / Right Spectrum) ---
    MediaOutletSeed(
        "pap.pl",
        "PAP (Polish Press Agency)",
        ("pap", "polska agencja prasowa"),
        "PL",
        PoliticalLeaning.CENTER,
        0.0,
        ReliabilityTier.HIGH,
        0.92,
        notes="Polish national wire agency",
    ),
    MediaOutletSeed(
        "rp.pl",
        "Rzeczpospolita",
        ("rzeczpospolita", "rp"),
        "PL",
        PoliticalLeaning.CENTER_RIGHT,
        0.30,
        ReliabilityTier.HIGH,
        0.88,
        notes="Polish center-right business & legal daily",
    ),
    MediaOutletSeed(
        "notesfrompoland.com",
        "Notes from Poland",
        ("notes from poland",),
        "PL",
        PoliticalLeaning.CENTER,
        -0.05,
        ReliabilityTier.HIGH,
        0.90,
        notes="English-language Polish news & analysis",
    ),
    MediaOutletSeed(
        "onet.pl",
        "Onet",
        ("onet", "wiadomosci.onet.pl"),
        "PL",
        PoliticalLeaning.CENTER_LEFT,
        -0.30,
        ReliabilityTier.HIGH,
        0.82,
    ),
    MediaOutletSeed(
        "tvn24.pl",
        "TVN24",
        ("tvn24",),
        "PL",
        PoliticalLeaning.CENTER_LEFT,
        -0.35,
        ReliabilityTier.HIGH,
        0.83,
    ),
    MediaOutletSeed(
        "polsatnews.pl",
        "Polsat News",
        ("polsat news", "polsatnews"),
        "PL",
        PoliticalLeaning.CENTER,
        0.0,
        ReliabilityTier.HIGH,
        0.84,
    ),
    MediaOutletSeed(
        "rmf24.pl",
        "RMF24",
        ("rmf24", "rmf fm"),
        "PL",
        PoliticalLeaning.CENTER,
        0.0,
        ReliabilityTier.HIGH,
        0.85,
    ),
    MediaOutletSeed(
        "interia.pl",
        "Interia",
        ("interia", "wydarzenia.interia.pl"),
        "PL",
        PoliticalLeaning.CENTER,
        0.05,
        ReliabilityTier.MEDIUM,
        0.78,
    ),
    MediaOutletSeed(
        "wyborcza.pl",
        "Gazeta Wyborcza",
        ("gazeta wyborcza", "wyborcza"),
        "PL",
        PoliticalLeaning.CENTER_LEFT,
        -0.50,
        ReliabilityTier.HIGH,
        0.82,
    ),
    MediaOutletSeed(
        "gazeta.pl",
        "Gazeta.pl",
        ("gazeta.pl",),
        "PL",
        PoliticalLeaning.CENTER_LEFT,
        -0.45,
        ReliabilityTier.MEDIUM,
        0.76,
    ),
    MediaOutletSeed(
        "oko.press",
        "OKO.press",
        ("oko.press",),
        "PL",
        PoliticalLeaning.LEFT,
        -0.65,
        ReliabilityTier.HIGH,
        0.83,
        notes="Polish investigative & fact-checking outlet",
    ),
    MediaOutletSeed(
        "dorzeczy.pl",
        "Do Rzeczy",
        ("do rzeczy",),
        "PL",
        PoliticalLeaning.RIGHT,
        0.70,
        ReliabilityTier.MEDIUM,
        0.62,
    ),
    MediaOutletSeed(
        "wpolityce.pl",
        "wPolityce.pl",
        ("wpolityce",),
        "PL",
        PoliticalLeaning.RIGHT,
        0.80,
        ReliabilityTier.LOW,
        0.45,
        notes="Strongly partisan right-wing commentary portal",
    ),
    MediaOutletSeed(
        "niezalezna.pl",
        "Niezależna.pl",
        ("niezalezna",),
        "PL",
        PoliticalLeaning.RIGHT,
        0.80,
        ReliabilityTier.LOW,
        0.44,
    ),
    MediaOutletSeed(
        "tvp.info",
        "TVP Info",
        ("tvp info", "tvp"),
        "PL",
        PoliticalLeaning.CENTER,
        0.0,
        ReliabilityTier.MEDIUM,
        0.70,
        is_state_media=True,
        notes="Polish public broadcaster (editorial line varies by administration)",
    ),
    MediaOutletSeed(
        "polskieradio.pl",
        "Polskie Radio",
        ("polskie radio",),
        "PL",
        PoliticalLeaning.CENTER,
        0.0,
        ReliabilityTier.MEDIUM,
        0.74,
        is_state_media=True,
    ),
    MediaOutletSeed(
        "wp.pl",
        "Wirtualna Polska",
        ("wirtualna polska", "wiadomosci.wp.pl", "wp"),
        "PL",
        PoliticalLeaning.CENTER,
        -0.05,
        ReliabilityTier.MEDIUM,
        0.78,
        notes="Major Polish news portal",
    ),
    MediaOutletSeed(
        "wprost.pl",
        "Wprost",
        ("wprost",),
        "PL",
        PoliticalLeaning.CENTER_RIGHT,
        0.25,
        ReliabilityTier.MEDIUM,
        0.75,
        notes="Polish weekly news & political magazine",
    ),
    MediaOutletSeed(
        "bankier.pl",
        "Bankier.pl",
        ("bankier", "bankier.pl"),
        "PL",
        PoliticalLeaning.CENTER,
        0.10,
        ReliabilityTier.HIGH,
        0.84,
        notes="Polish financial and economic news portal",
    ),
    # --- Major European National Dailies & Public Broadcasters ---
    MediaOutletSeed(
        "tagesschau.de",
        "Tagesschau",
        ("tagesschau", "ard"),
        "DE",
        PoliticalLeaning.CENTER,
        -0.05,
        ReliabilityTier.HIGH,
        0.92,
        notes="German public broadcast news service (ARD)",
    ),
    MediaOutletSeed(
        "spiegel.de",
        "Der Spiegel",
        ("der spiegel", "spiegel"),
        "DE",
        PoliticalLeaning.CENTER_LEFT,
        -0.35,
        ReliabilityTier.HIGH,
        0.88,
    ),
    MediaOutletSeed(
        "zeit.de",
        "Die Zeit",
        ("die zeit", "zeit"),
        "DE",
        PoliticalLeaning.CENTER_LEFT,
        -0.30,
        ReliabilityTier.HIGH,
        0.90,
        notes="German weekly national newspaper",
    ),
    MediaOutletSeed(
        "faz.net",
        "Frankfurter Allgemeine Zeitung",
        ("faz", "frankfurter allgemeine"),
        "DE",
        PoliticalLeaning.CENTER_RIGHT,
        0.30,
        ReliabilityTier.HIGH,
        0.90,
    ),
    MediaOutletSeed(
        "lemonde.fr",
        "Le Monde",
        ("le monde",),
        "FR",
        PoliticalLeaning.CENTER_LEFT,
        -0.25,
        ReliabilityTier.HIGH,
        0.90,
    ),
    MediaOutletSeed(
        "lefigaro.fr",
        "Le Figaro",
        ("le figaro", "figaro"),
        "FR",
        PoliticalLeaning.CENTER_RIGHT,
        0.35,
        ReliabilityTier.HIGH,
        0.86,
        notes="French center-right daily newspaper",
    ),
    MediaOutletSeed(
        "francetvinfo.fr",
        "Franceinfo",
        ("franceinfo", "france info", "franceinfo.fr"),
        "FR",
        PoliticalLeaning.CENTER,
        -0.10,
        ReliabilityTier.HIGH,
        0.88,
        notes="French public news broadcaster",
    ),
    MediaOutletSeed(
        "ansa.it",
        "ANSA",
        ("ansa",),
        "IT",
        PoliticalLeaning.CENTER,
        0.0,
        ReliabilityTier.HIGH,
        0.91,
        notes="Italian national news wire agency",
    ),
    MediaOutletSeed(
        "repubblica.it",
        "La Repubblica",
        ("la repubblica", "repubblica"),
        "IT",
        PoliticalLeaning.CENTER_LEFT,
        -0.35,
        ReliabilityTier.HIGH,
        0.83,
        notes="Italian center-left national daily",
    ),
    MediaOutletSeed(
        "corriere.it",
        "Corriere della Sera",
        ("corriere della sera", "corriere", "corriereobjects.it"),
        "IT",
        PoliticalLeaning.CENTER,
        0.05,
        ReliabilityTier.HIGH,
        0.88,
        notes="Italian national daily newspaper",
    ),
    MediaOutletSeed(
        "elpais.com",
        "El País",
        ("el pais", "el país"),
        "ES",
        PoliticalLeaning.CENTER_LEFT,
        -0.30,
        ReliabilityTier.HIGH,
        0.87,
        notes="Spanish national daily newspaper",
    ),
    MediaOutletSeed(
        "elmundo.es",
        "El Mundo",
        ("el mundo", "uecdn.es"),
        "ES",
        PoliticalLeaning.CENTER_RIGHT,
        0.35,
        ReliabilityTier.HIGH,
        0.83,
        notes="Spanish center-right national daily",
    ),
    MediaOutletSeed(
        "nos.nl",
        "NOS",
        ("nos", "nos nieuws"),
        "NL",
        PoliticalLeaning.CENTER,
        -0.05,
        ReliabilityTier.HIGH,
        0.91,
        notes="Dutch public news broadcaster",
    ),
    MediaOutletSeed(
        "lrt.lt",
        "LRT",
        ("lrt",),
        "LT",
        PoliticalLeaning.CENTER,
        0.0,
        ReliabilityTier.HIGH,
        0.89,
        notes="Lithuanian National Radio and Television",
    ),
    MediaOutletSeed(
        "err.ee",
        "ERR",
        ("err", "err news"),
        "EE",
        PoliticalLeaning.CENTER,
        0.0,
        ReliabilityTier.HIGH,
        0.90,
        notes="Estonian Public Broadcasting",
    ),
    MediaOutletSeed(
        "svt.se",
        "SVT",
        ("svt", "svt nyheter"),
        "SE",
        PoliticalLeaning.CENTER,
        -0.05,
        ReliabilityTier.HIGH,
        0.91,
        notes="Swedish public television news",
    ),
    MediaOutletSeed(
        "dr.dk",
        "DR",
        ("dr", "dr nyheder"),
        "DK",
        PoliticalLeaning.CENTER,
        -0.05,
        ReliabilityTier.HIGH,
        0.91,
        notes="Danish Broadcasting Corporation",
    ),
    MediaOutletSeed(
        "rte.ie",
        "RTÉ",
        ("rte", "rté"),
        "IE",
        PoliticalLeaning.CENTER,
        -0.05,
        ReliabilityTier.HIGH,
        0.90,
        notes="Irish public service broadcaster",
    ),
    MediaOutletSeed(
        "businessinsider.com.pl",
        "Business Insider Polska",
        ("business insider polska",),
        "PL",
        PoliticalLeaning.CENTER,
        0.05,
        ReliabilityTier.HIGH,
        0.82,
        notes="Polish business and economic newsroom",
    ),
    MediaOutletSeed(
        "money.pl",
        "Money.pl",
        ("money.pl",),
        "PL",
        PoliticalLeaning.CENTER,
        0.05,
        ReliabilityTier.HIGH,
        0.82,
        notes="Polish economic and financial news portal",
    ),
    MediaOutletSeed(
        "vrt.be",
        "VRT NWS",
        ("vrt", "vrt nws"),
        "BE",
        PoliticalLeaning.CENTER,
        -0.05,
        ReliabilityTier.HIGH,
        0.91,
        notes="Belgian Flemish public broadcaster",
    ),
    MediaOutletSeed(
        "derstandard.at",
        "Der Standard",
        ("der standard",),
        "AT",
        PoliticalLeaning.CENTER_LEFT,
        -0.30,
        ReliabilityTier.HIGH,
        0.88,
        notes="Austrian national daily newspaper",
    ),
    MediaOutletSeed(
        "srf.ch",
        "SRF",
        ("srf",),
        "CH",
        PoliticalLeaning.CENTER,
        -0.05,
        ReliabilityTier.HIGH,
        0.92,
        notes="Swiss German-language public broadcaster",
    ),
    MediaOutletSeed(
        "nzz.ch",
        "Neue Zürcher Zeitung",
        ("nzz", "neue zürcher zeitung"),
        "CH",
        PoliticalLeaning.CENTER_RIGHT,
        0.30,
        ReliabilityTier.HIGH,
        0.90,
        notes="Swiss German-language daily newspaper",
    ),
    MediaOutletSeed(
        "ceskatelevize.cz",
        "ČT24",
        ("ct24", "čt24"),
        "CZ",
        PoliticalLeaning.CENTER,
        0.0,
        ReliabilityTier.HIGH,
        0.91,
        notes="Czech public news television channel",
    ),
    MediaOutletSeed(
        "dennikn.sk",
        "Denník N",
        ("dennik n", "denník n"),
        "SK",
        PoliticalLeaning.CENTER_LEFT,
        -0.25,
        ReliabilityTier.HIGH,
        0.87,
        notes="Independent Slovak daily newspaper",
    ),
    MediaOutletSeed(
        "sme.sk",
        "SME",
        ("sme",),
        "SK",
        PoliticalLeaning.CENTER_LEFT,
        -0.20,
        ReliabilityTier.HIGH,
        0.86,
        notes="Slovak daily newspaper",
    ),
    MediaOutletSeed(
        "telex.hu",
        "Telex",
        ("telex",),
        "HU",
        PoliticalLeaning.CENTER_LEFT,
        -0.25,
        ReliabilityTier.HIGH,
        0.86,
        notes="Independent Hungarian news portal",
    ),
    MediaOutletSeed(
        "hungarytoday.hu",
        "Hungary Today",
        ("hungary today",),
        "HU",
        PoliticalLeaning.CENTER_RIGHT,
        0.35,
        ReliabilityTier.MEDIUM,
        0.70,
        notes="English-language Hungarian news portal",
    ),
    MediaOutletSeed(
        "digi24.ro",
        "Digi24",
        ("digi24",),
        "RO",
        PoliticalLeaning.CENTER,
        0.0,
        ReliabilityTier.HIGH,
        0.84,
        notes="Romanian news television network",
    ),
    MediaOutletSeed(
        "romania-insider.com",
        "Romania Insider",
        ("romania insider",),
        "RO",
        PoliticalLeaning.CENTER,
        0.0,
        ReliabilityTier.HIGH,
        0.85,
        notes="English-language Romanian news portal",
    ),
    MediaOutletSeed(
        "observador.pt",
        "Observador",
        ("observador",),
        "PT",
        PoliticalLeaning.CENTER_RIGHT,
        0.25,
        ReliabilityTier.HIGH,
        0.83,
        notes="Portuguese digital daily newspaper",
    ),
    MediaOutletSeed(
        "yle.fi",
        "Yle",
        ("yle", "yle news"),
        "FI",
        PoliticalLeaning.CENTER,
        -0.05,
        ReliabilityTier.HIGH,
        0.92,
        notes="Finnish national public broadcaster",
    ),
    MediaOutletSeed(
        "nrk.no",
        "NRK",
        ("nrk",),
        "NO",
        PoliticalLeaning.CENTER,
        -0.05,
        ReliabilityTier.HIGH,
        0.92,
        notes="Norwegian Broadcasting Corporation",
    ),
    MediaOutletSeed(
        "lsm.lv",
        "LSM",
        ("lsm",),
        "LV",
        PoliticalLeaning.CENTER,
        0.0,
        ReliabilityTier.HIGH,
        0.90,
        notes="Public Broadcasting of Latvia",
    ),
    MediaOutletSeed(
        "ukrinform.net",
        "Ukrinform",
        ("ukrinform",),
        "UA",
        PoliticalLeaning.CENTER,
        0.0,
        ReliabilityTier.HIGH,
        0.82,
        is_state_media=True,
        notes="Ukrainian national news agency",
    ),
    MediaOutletSeed(
        "pravda.com.ua",
        "Ukrainska Pravda",
        ("ukrainska pravda",),
        "UA",
        PoliticalLeaning.CENTER,
        -0.10,
        ReliabilityTier.HIGH,
        0.84,
        notes="Independent Ukrainian online newspaper",
    ),
    # --- Major US & UK Media Across the Spectrum ---
    MediaOutletSeed(
        "nytimes.com",
        "The New York Times",
        ("the new york times", "new york times", "nyt"),
        "US",
        PoliticalLeaning.CENTER_LEFT,
        -0.40,
        ReliabilityTier.HIGH,
        0.88,
    ),
    MediaOutletSeed(
        "washingtonpost.com",
        "The Washington Post",
        ("the washington post", "washington post"),
        "US",
        PoliticalLeaning.CENTER_LEFT,
        -0.40,
        ReliabilityTier.HIGH,
        0.86,
    ),
    MediaOutletSeed(
        "wsj.com",
        "The Wall Street Journal",
        ("the wall street journal", "wall street journal", "wsj"),
        "US",
        PoliticalLeaning.CENTER_RIGHT,
        0.35,
        ReliabilityTier.HIGH,
        0.89,
    ),
    MediaOutletSeed(
        "theguardian.com",
        "The Guardian",
        ("the guardian", "guardian"),
        "GB",
        PoliticalLeaning.CENTER_LEFT,
        -0.50,
        ReliabilityTier.HIGH,
        0.84,
    ),
    MediaOutletSeed(
        "cnn.com",
        "CNN",
        ("cnn",),
        "US",
        PoliticalLeaning.CENTER_LEFT,
        -0.45,
        ReliabilityTier.MEDIUM,
        0.74,
    ),
    MediaOutletSeed(
        "foxnews.com",
        "Fox News",
        ("fox news", "foxnews"),
        "US",
        PoliticalLeaning.RIGHT,
        0.70,
        ReliabilityTier.MEDIUM,
        0.56,
    ),
    MediaOutletSeed(
        "nypost.com",
        "New York Post",
        ("new york post", "nypost"),
        "US",
        PoliticalLeaning.CENTER_RIGHT,
        0.55,
        ReliabilityTier.MEDIUM,
        0.58,
    ),
    MediaOutletSeed(
        "newsweek.com",
        "Newsweek",
        ("newsweek",),
        "US",
        PoliticalLeaning.CENTER,
        -0.05,
        ReliabilityTier.MEDIUM,
        0.72,
    ),
    MediaOutletSeed(
        "independent.co.uk",
        "The Independent",
        ("the independent", "independent"),
        "GB",
        PoliticalLeaning.CENTER_LEFT,
        -0.45,
        ReliabilityTier.MEDIUM,
        0.74,
    ),
    MediaOutletSeed(
        "dailymail.co.uk",
        "Daily Mail",
        ("dailymail.com", "daily mail", "dailymail"),
        "GB",
        PoliticalLeaning.RIGHT,
        0.65,
        ReliabilityTier.LOW,
        0.42,
        notes="Tabloid with mixed factual reporting",
    ),
    MediaOutletSeed(
        "express.co.uk",
        "Daily Express",
        ("daily express", "express"),
        "GB",
        PoliticalLeaning.RIGHT,
        0.70,
        ReliabilityTier.LOW,
        0.40,
        notes="UK right-leaning tabloid",
    ),
    MediaOutletSeed(
        "mirror.co.uk",
        "Daily Mirror",
        ("daily mirror", "mirror"),
        "GB",
        PoliticalLeaning.LEFT,
        -0.65,
        ReliabilityTier.LOW,
        0.44,
        notes="UK left-leaning tabloid",
    ),
    MediaOutletSeed(
        "dailykos.com",
        "Daily Kos",
        ("daily kos",),
        "US",
        PoliticalLeaning.LEFT,
        -0.85,
        ReliabilityTier.LOW,
        0.42,
        notes="Strongly partisan progressive blog",
    ),
    MediaOutletSeed(
        "aljazeera.com",
        "Al Jazeera",
        ("al jazeera", "aljazeera"),
        "QA",
        PoliticalLeaning.CENTER_LEFT,
        -0.25,
        ReliabilityTier.MEDIUM,
        0.72,
        is_state_media=True,
        notes="Qatari state-funded international broadcaster",
    ),
    MediaOutletSeed(
        "aa.com.tr",
        "Anadolu Agency",
        ("aa", "anadolu agency"),
        "TR",
        PoliticalLeaning.CENTER_RIGHT,
        0.35,
        ReliabilityTier.MEDIUM,
        0.60,
        is_state_media=True,
        notes="Turkish state-run news agency",
    ),
    MediaOutletSeed(
        "yahoo.com",
        "Yahoo News",
        ("yahoo", "yahoo news", "news.yahoo.com"),
        "US",
        PoliticalLeaning.CENTER_LEFT,
        -0.20,
        ReliabilityTier.MEDIUM,
        0.74,
        notes="News aggregator",
    ),
    MediaOutletSeed(
        "aol.com",
        "AOL News",
        ("aol", "aol.co.uk"),
        "US",
        PoliticalLeaning.CENTER,
        -0.10,
        ReliabilityTier.MEDIUM,
        0.70,
        notes="News aggregator",
    ),
    MediaOutletSeed(
        "prnewswire.com",
        "PR Newswire",
        ("prnewswire",),
        "US",
        PoliticalLeaning.CENTER,
        0.0,
        ReliabilityTier.LOW,
        0.35,
        notes="Press release distribution wire (unvetted promotional copy)",
    ),
    MediaOutletSeed(
        "targetednews.com",
        "Targeted News Service",
        ("targetednews",),
        "US",
        PoliticalLeaning.CENTER,
        0.0,
        ReliabilityTier.LOW,
        0.40,
        notes="Automated press release syndicator",
    ),
    MediaOutletSeed(
        "winnipegfreepress.com",
        "Winnipeg Free Press",
        ("winnipeg free press",),
        "CA",
        PoliticalLeaning.CENTER_LEFT,
        -0.20,
        ReliabilityTier.HIGH,
        0.84,
    ),
    MediaOutletSeed(
        "timesofindia.indiatimes.com",
        "The Times of India",
        ("times of india",),
        "IN",
        PoliticalLeaning.CENTER_RIGHT,
        0.25,
        ReliabilityTier.MEDIUM,
        0.68,
    ),
    # --- Expanded European, Ukrainian, US, UK & International Outlets ---
    MediaOutletSeed(
        "cbsnews.com",
        "CBS News",
        ("cbs news", "cbs"),
        "US",
        PoliticalLeaning.CENTER_LEFT,
        -0.25,
        ReliabilityTier.HIGH,
        0.86,
    ),
    MediaOutletSeed(
        "abcnews.com",
        "ABC News",
        ("abc news", "abcnews.go.com"),
        "US",
        PoliticalLeaning.CENTER_LEFT,
        -0.25,
        ReliabilityTier.HIGH,
        0.86,
    ),
    MediaOutletSeed(
        "latimes.com",
        "Los Angeles Times",
        ("los angeles times", "la times"),
        "US",
        PoliticalLeaning.CENTER_LEFT,
        -0.35,
        ReliabilityTier.HIGH,
        0.86,
    ),
    MediaOutletSeed(
        "bostonglobe.com",
        "The Boston Globe",
        ("boston globe", "the boston globe"),
        "US",
        PoliticalLeaning.CENTER_LEFT,
        -0.40,
        ReliabilityTier.HIGH,
        0.86,
    ),
    MediaOutletSeed(
        "forbes.com",
        "Forbes",
        ("forbes",),
        "US",
        PoliticalLeaning.CENTER_RIGHT,
        0.20,
        ReliabilityTier.HIGH,
        0.82,
    ),
    MediaOutletSeed(
        "axios.com",
        "Axios",
        ("axios",),
        "US",
        PoliticalLeaning.CENTER_LEFT,
        -0.20,
        ReliabilityTier.HIGH,
        0.87,
    ),
    MediaOutletSeed(
        "businessinsider.com",
        "Business Insider",
        ("business insider", "markets.businessinsider.com"),
        "US",
        PoliticalLeaning.CENTER_LEFT,
        -0.20,
        ReliabilityTier.MEDIUM,
        0.78,
    ),
    MediaOutletSeed(
        "thetimes.com",
        "The Times",
        ("the times", "thetimes.co.uk"),
        "GB",
        PoliticalLeaning.CENTER_RIGHT,
        0.30,
        ReliabilityTier.HIGH,
        0.88,
    ),
    MediaOutletSeed(
        "news.sky.com",
        "Sky News",
        ("sky news", "sky.com"),
        "GB",
        PoliticalLeaning.CENTER,
        0.05,
        ReliabilityTier.HIGH,
        0.84,
    ),
    MediaOutletSeed(
        "ibtimes.co.uk",
        "International Business Times UK",
        ("ibtimes uk", "ibtimes.com"),
        "GB",
        PoliticalLeaning.CENTER,
        0.0,
        ReliabilityTier.MEDIUM,
        0.74,
    ),
    MediaOutletSeed(
        "thenational.scot",
        "The National (Scotland)",
        ("the national scotland",),
        "GB",
        PoliticalLeaning.LEFT,
        -0.60,
        ReliabilityTier.MEDIUM,
        0.66,
    ),
    MediaOutletSeed(
        "heraldscotland.com",
        "The Herald (Scotland)",
        ("herald scotland",),
        "GB",
        PoliticalLeaning.CENTER,
        -0.05,
        ReliabilityTier.HIGH,
        0.82,
    ),
    MediaOutletSeed(
        "dailyrecord.co.uk",
        "Daily Record",
        ("daily record",),
        "GB",
        PoliticalLeaning.CENTER_LEFT,
        -0.45,
        ReliabilityTier.MEDIUM,
        0.60,
    ),
    MediaOutletSeed(
        "dailystar.co.uk",
        "Daily Star",
        ("daily star",),
        "GB",
        PoliticalLeaning.CENTER_RIGHT,
        0.25,
        ReliabilityTier.LOW,
        0.42,
    ),
    MediaOutletSeed(
        "metro.co.uk",
        "Metro UK",
        ("metro uk", "metro"),
        "GB",
        PoliticalLeaning.CENTER,
        -0.10,
        ReliabilityTier.MEDIUM,
        0.66,
    ),
    MediaOutletSeed(
        "lbc.co.uk",
        "LBC",
        ("lbc",),
        "GB",
        PoliticalLeaning.CENTER,
        0.05,
        ReliabilityTier.MEDIUM,
        0.76,
    ),
    MediaOutletSeed(
        "manchestereveningnews.co.uk",
        "Manchester Evening News",
        ("manchester evening news",),
        "GB",
        PoliticalLeaning.CENTER_LEFT,
        -0.25,
        ReliabilityTier.MEDIUM,
        0.70,
    ),
    MediaOutletSeed(
        "liverpoolecho.co.uk",
        "Liverpool Echo",
        ("liverpool echo",),
        "GB",
        PoliticalLeaning.CENTER_LEFT,
        -0.30,
        ReliabilityTier.MEDIUM,
        0.68,
    ),
    MediaOutletSeed(
        "walesonline.co.uk",
        "WalesOnline",
        ("walesonline",),
        "GB",
        PoliticalLeaning.CENTER_LEFT,
        -0.20,
        ReliabilityTier.MEDIUM,
        0.68,
    ),
    MediaOutletSeed(
        "belfastlive.co.uk",
        "Belfast Live",
        ("belfast live",),
        "GB",
        PoliticalLeaning.CENTER,
        0.0,
        ReliabilityTier.MEDIUM,
        0.70,
    ),
    MediaOutletSeed(
        "irishnews.com",
        "The Irish News",
        ("irish news",),
        "GB",
        PoliticalLeaning.CENTER_LEFT,
        -0.25,
        ReliabilityTier.HIGH,
        0.84,
    ),
    MediaOutletSeed(
        "irishmirror.ie",
        "Irish Mirror",
        ("irish mirror",),
        "IE",
        PoliticalLeaning.CENTER_LEFT,
        -0.40,
        ReliabilityTier.MEDIUM,
        0.58,
    ),
    MediaOutletSeed(
        "morningstaronline.co.uk",
        "Morning Star",
        ("morning star",),
        "GB",
        PoliticalLeaning.LEFT,
        -0.85,
        ReliabilityTier.MEDIUM,
        0.55,
    ),
    MediaOutletSeed(
        "rfi.fr",
        "Radio France Internationale",
        ("rfi",),
        "FR",
        PoliticalLeaning.CENTER,
        -0.10,
        ReliabilityTier.HIGH,
        0.90,
        notes="French international public radio",
    ),
    MediaOutletSeed(
        "lavanguardia.com",
        "La Vanguardia",
        ("la vanguardia",),
        "ES",
        PoliticalLeaning.CENTER,
        -0.05,
        ReliabilityTier.HIGH,
        0.85,
    ),
    MediaOutletSeed(
        "abc.es",
        "ABC (Spain)",
        ("abc.es",),
        "ES",
        PoliticalLeaning.RIGHT,
        0.60,
        ReliabilityTier.MEDIUM,
        0.76,
    ),
    MediaOutletSeed(
        "larazon.es",
        "La Razón",
        ("la razon", "la razón"),
        "ES",
        PoliticalLeaning.RIGHT,
        0.65,
        ReliabilityTier.MEDIUM,
        0.72,
    ),
    MediaOutletSeed(
        "20minutos.es",
        "20minutos",
        ("20minutos",),
        "ES",
        PoliticalLeaning.CENTER,
        -0.05,
        ReliabilityTier.MEDIUM,
        0.78,
    ),
    MediaOutletSeed(
        "elconfidencial.com",
        "El Confidencial",
        ("el confidencial",),
        "ES",
        PoliticalLeaning.CENTER_RIGHT,
        0.25,
        ReliabilityTier.HIGH,
        0.84,
    ),
    MediaOutletSeed(
        "libertaddigital.com",
        "Libertad Digital",
        ("libertad digital",),
        "ES",
        PoliticalLeaning.RIGHT,
        0.75,
        ReliabilityTier.MEDIUM,
        0.62,
    ),
    MediaOutletSeed(
        "sapo.pt",
        "SAPO",
        ("sapo",),
        "PT",
        PoliticalLeaning.CENTER,
        0.0,
        ReliabilityTier.MEDIUM,
        0.78,
    ),
    MediaOutletSeed(
        "theportugalnews.com",
        "The Portugal News",
        ("the portugal news",),
        "PT",
        PoliticalLeaning.CENTER,
        0.0,
        ReliabilityTier.HIGH,
        0.82,
    ),
    MediaOutletSeed(
        "vrtnws.be",
        "VRT NWS (vrtnws.be)",
        ("vrtnws.be",),
        "BE",
        PoliticalLeaning.CENTER,
        -0.05,
        ReliabilityTier.HIGH,
        0.91,
    ),
    MediaOutletSeed(
        "finanznachrichten.de",
        "FinanzNachrichten",
        ("finanznachrichten",),
        "DE",
        PoliticalLeaning.CENTER,
        0.05,
        ReliabilityTier.HIGH,
        0.82,
    ),
    MediaOutletSeed(
        "24-ore.com",
        "24-ore",
        ("24-ore",),
        "IT",
        PoliticalLeaning.CENTER,
        0.0,
        ReliabilityTier.MEDIUM,
        0.70,
    ),
    MediaOutletSeed(
        "cyprus-mail.com",
        "Cyprus Mail",
        ("cyprus mail",),
        "CY",
        PoliticalLeaning.CENTER,
        0.0,
        ReliabilityTier.HIGH,
        0.84,
    ),
    MediaOutletSeed(
        "timesofmalta.com",
        "Times of Malta",
        ("times of malta",),
        "MT",
        PoliticalLeaning.CENTER,
        0.0,
        ReliabilityTier.HIGH,
        0.86,
    ),
    MediaOutletSeed(
        "iltalehti.fi",
        "Iltalehti",
        ("iltalehti",),
        "FI",
        PoliticalLeaning.CENTER,
        0.05,
        ReliabilityTier.HIGH,
        0.82,
    ),
    MediaOutletSeed(
        "15min.lt",
        "15min",
        ("15min",),
        "LT",
        PoliticalLeaning.CENTER,
        0.0,
        ReliabilityTier.HIGH,
        0.84,
    ),
    MediaOutletSeed(
        "index.hr",
        "Index.hr",
        ("index.hr",),
        "HR",
        PoliticalLeaning.CENTER_LEFT,
        -0.25,
        ReliabilityTier.MEDIUM,
        0.76,
    ),
    MediaOutletSeed(
        "vecernji.hr",
        "Večernji list",
        ("vecernji list", "večernji list"),
        "HR",
        PoliticalLeaning.CENTER_RIGHT,
        0.30,
        ReliabilityTier.HIGH,
        0.80,
    ),
    MediaOutletSeed(
        "stiripesurse.ro",
        "Știri pe surse",
        ("stiripesurse",),
        "RO",
        PoliticalLeaning.CENTER,
        0.05,
        ReliabilityTier.MEDIUM,
        0.70,
    ),
    MediaOutletSeed(
        "ziare.com",
        "Ziare.com",
        ("ziare.com",),
        "RO",
        PoliticalLeaning.CENTER,
        0.0,
        ReliabilityTier.MEDIUM,
        0.76,
    ),
    MediaOutletSeed(
        "adevarul.ro",
        "Adevărul",
        ("adevarul", "adevărul"),
        "RO",
        PoliticalLeaning.CENTER,
        0.0,
        ReliabilityTier.HIGH,
        0.82,
    ),
    MediaOutletSeed(
        "business24.ro",
        "Business24.ro",
        ("business24.ro",),
        "RO",
        PoliticalLeaning.CENTER,
        0.05,
        ReliabilityTier.MEDIUM,
        0.74,
    ),
    MediaOutletSeed(
        "fakti.bg",
        "Fakti.bg",
        ("fakti.bg",),
        "BG",
        PoliticalLeaning.CENTER,
        0.0,
        ReliabilityTier.MEDIUM,
        0.72,
    ),
    MediaOutletSeed(
        "inewsgr.com",
        "iNewsgr",
        ("inewsgr",),
        "GR",
        PoliticalLeaning.CENTER,
        0.0,
        ReliabilityTier.MEDIUM,
        0.70,
    ),
    MediaOutletSeed(
        "bankingnews.gr",
        "BankingNews Greece",
        ("bankingnews.gr",),
        "GR",
        PoliticalLeaning.CENTER_RIGHT,
        0.20,
        ReliabilityTier.MEDIUM,
        0.68,
    ),
    MediaOutletSeed(
        "in.gr",
        "in.gr",
        ("in.gr",),
        "GR",
        PoliticalLeaning.CENTER,
        0.0,
        ReliabilityTier.HIGH,
        0.80,
    ),
    MediaOutletSeed(
        "protothema.gr",
        "Proto Thema",
        ("proto thema",),
        "GR",
        PoliticalLeaning.CENTER_RIGHT,
        0.35,
        ReliabilityTier.MEDIUM,
        0.74,
    ),
    MediaOutletSeed(
        "newpost.gr",
        "Newpost.gr",
        ("newpost.gr",),
        "GR",
        PoliticalLeaning.CENTER,
        0.0,
        ReliabilityTier.MEDIUM,
        0.72,
    ),
    MediaOutletSeed(
        "politika.rs",
        "Politika",
        ("politika.rs",),
        "RS",
        PoliticalLeaning.CENTER_RIGHT,
        0.30,
        ReliabilityTier.MEDIUM,
        0.72,
    ),
    MediaOutletSeed(
        "blic.rs",
        "Blic",
        ("blic",),
        "RS",
        PoliticalLeaning.CENTER,
        0.0,
        ReliabilityTier.MEDIUM,
        0.68,
    ),
    MediaOutletSeed(
        "novosti.rs",
        "Večernje novosti",
        ("novosti.rs",),
        "RS",
        PoliticalLeaning.RIGHT,
        0.60,
        ReliabilityTier.LOW,
        0.48,
    ),
    MediaOutletSeed(
        "naslovi.net",
        "Naslovi.net",
        ("naslovi.net",),
        "RS",
        PoliticalLeaning.CENTER,
        0.0,
        ReliabilityTier.MEDIUM,
        0.70,
    ),
    MediaOutletSeed(
        "informer.rs",
        "Informer",
        ("informer.rs",),
        "RS",
        PoliticalLeaning.RIGHT,
        0.75,
        ReliabilityTier.LOW,
        0.35,
    ),
    MediaOutletSeed(
        "telegrafi.com",
        "Telegrafi",
        ("telegrafi",),
        "XK",
        PoliticalLeaning.CENTER,
        0.0,
        ReliabilityTier.MEDIUM,
        0.74,
    ),
    MediaOutletSeed(
        "albeu.com",
        "Albeu",
        ("albeu",),
        "AL",
        PoliticalLeaning.CENTER,
        0.0,
        ReliabilityTier.MEDIUM,
        0.70,
    ),
    MediaOutletSeed(
        "botasot.info",
        "Bota Sot",
        ("bota sot",),
        "XK",
        PoliticalLeaning.CENTER_RIGHT,
        0.25,
        ReliabilityTier.MEDIUM,
        0.66,
    ),
    MediaOutletSeed(
        "kyivindependent.com",
        "The Kyiv Independent",
        ("kyiv independent", "the kyiv independent"),
        "UA",
        PoliticalLeaning.CENTER,
        -0.05,
        ReliabilityTier.HIGH,
        0.88,
    ),
    MediaOutletSeed(
        "en.interfax.com.ua",
        "Interfax-Ukraine",
        ("interfax.com.ua", "interfax-ukraine"),
        "UA",
        PoliticalLeaning.CENTER,
        0.0,
        ReliabilityTier.HIGH,
        0.86,
    ),
    MediaOutletSeed(
        "unn.ua",
        "UNN",
        ("unn", "unn.com.ua"),
        "UA",
        PoliticalLeaning.CENTER,
        0.0,
        ReliabilityTier.MEDIUM,
        0.76,
    ),
    MediaOutletSeed(
        "24tv.ua",
        "24 Kanal",
        ("24tv", "24 kanal"),
        "UA",
        PoliticalLeaning.CENTER,
        0.0,
        ReliabilityTier.MEDIUM,
        0.76,
    ),
    MediaOutletSeed(
        "glavcom.ua",
        "Glavcom",
        ("glavcom",),
        "UA",
        PoliticalLeaning.CENTER,
        0.0,
        ReliabilityTier.MEDIUM,
        0.74,
    ),
    MediaOutletSeed(
        "obozrevatel.com",
        "Obozrevatel",
        ("obozrevatel",),
        "UA",
        PoliticalLeaning.CENTER,
        0.0,
        ReliabilityTier.MEDIUM,
        0.72,
    ),
    MediaOutletSeed(
        "focus.ua",
        "Focus Ukraine",
        ("focus.ua",),
        "UA",
        PoliticalLeaning.CENTER,
        0.0,
        ReliabilityTier.MEDIUM,
        0.76,
    ),
    MediaOutletSeed(
        "tsn.ua",
        "TSN",
        ("tsn.ua",),
        "UA",
        PoliticalLeaning.CENTER,
        0.0,
        ReliabilityTier.MEDIUM,
        0.76,
    ),
    MediaOutletSeed(
        "glavred.info",
        "Glavred",
        ("glavred",),
        "UA",
        PoliticalLeaning.CENTER,
        0.0,
        ReliabilityTier.MEDIUM,
        0.70,
    ),
    MediaOutletSeed(
        "themoscowtimes.com",
        "The Moscow Times",
        ("the moscow times", "moscow times"),
        "NL",
        PoliticalLeaning.CENTER_LEFT,
        -0.25,
        ReliabilityTier.HIGH,
        0.84,
        notes="Independent English-language coverage of Russia (Amsterdam-based)",
    ),
    MediaOutletSeed(
        "rbc.ru",
        "RBC",
        ("rbc",),
        "RU",
        PoliticalLeaning.CENTER,
        0.05,
        ReliabilityTier.MEDIUM,
        0.64,
    ),
    MediaOutletSeed(
        "vedomosti.ru",
        "Vedomosti",
        ("vedomosti",),
        "RU",
        PoliticalLeaning.CENTER_RIGHT,
        0.20,
        ReliabilityTier.MEDIUM,
        0.60,
    ),
    MediaOutletSeed(
        "interfax.ru",
        "Interfax",
        ("interfax",),
        "RU",
        PoliticalLeaning.CENTER,
        0.15,
        ReliabilityTier.MEDIUM,
        0.62,
    ),
    MediaOutletSeed(
        "ria.ru",
        "RIA Novosti",
        ("ria novosti",),
        "RU",
        PoliticalLeaning.RIGHT,
        0.70,
        ReliabilityTier.LOW,
        0.25,
        is_state_media=True,
        notes="Russian state news agency",
    ),
    MediaOutletSeed(
        "russiatoday.ru",
        "RT",
        ("rt.com", "russia today"),
        "RU",
        PoliticalLeaning.RIGHT,
        0.75,
        ReliabilityTier.LOW,
        0.20,
        is_state_media=True,
        notes="Russian state-controlled international network",
    ),
    MediaOutletSeed(
        "lenta.ru",
        "Lenta.ru",
        ("lenta.ru",),
        "RU",
        PoliticalLeaning.CENTER_RIGHT,
        0.45,
        ReliabilityTier.LOW,
        0.35,
        is_state_media=True,
    ),
    MediaOutletSeed(
        "vz.ru",
        "Vzglyad",
        ("vz.ru",),
        "RU",
        PoliticalLeaning.RIGHT,
        0.65,
        ReliabilityTier.LOW,
        0.30,
    ),
    MediaOutletSeed(
        "rg.ru",
        "Rossiyskaya Gazeta",
        ("rg.ru",),
        "RU",
        PoliticalLeaning.RIGHT,
        0.60,
        ReliabilityTier.LOW,
        0.30,
        is_state_media=True,
    ),
    MediaOutletSeed(
        "vesti.ru",
        "Vesti",
        ("vesti.ru",),
        "RU",
        PoliticalLeaning.RIGHT,
        0.70,
        ReliabilityTier.LOW,
        0.25,
        is_state_media=True,
    ),
    MediaOutletSeed(
        "aif.ru",
        "Argumenty i Fakty",
        ("aif.ru",),
        "RU",
        PoliticalLeaning.CENTER_RIGHT,
        0.50,
        ReliabilityTier.LOW,
        0.35,
    ),
    MediaOutletSeed(
        "iz.ru",
        "Izvestia",
        ("izvestia", "iz.ru"),
        "RU",
        PoliticalLeaning.RIGHT,
        0.60,
        ReliabilityTier.LOW,
        0.32,
    ),
    MediaOutletSeed(
        "life.ru",
        "Life.ru",
        ("life.ru",),
        "RU",
        PoliticalLeaning.RIGHT,
        0.55,
        ReliabilityTier.LOW,
        0.30,
    ),
    MediaOutletSeed(
        "news.mail.ru",
        "Mail.ru News",
        ("mail.ru",),
        "RU",
        PoliticalLeaning.CENTER_RIGHT,
        0.35,
        ReliabilityTier.LOW,
        0.40,
    ),
    MediaOutletSeed(
        "mk.ru",
        "Moskovskij Komsomolets",
        ("mk.ru",),
        "RU",
        PoliticalLeaning.CENTER_RIGHT,
        0.45,
        ReliabilityTier.LOW,
        0.38,
    ),
    MediaOutletSeed(
        "m24.ru",
        "Moscow 24",
        ("m24.ru",),
        "RU",
        PoliticalLeaning.CENTER_RIGHT,
        0.40,
        ReliabilityTier.LOW,
        0.35,
        is_state_media=True,
    ),
    MediaOutletSeed(
        "runews24.ru",
        "RuNews24",
        ("runews24.ru",),
        "RU",
        PoliticalLeaning.CENTER_RIGHT,
        0.40,
        ReliabilityTier.LOW,
        0.35,
    ),
    MediaOutletSeed(
        "1prime.ru",
        "PRIME News Agency",
        ("1prime.ru",),
        "RU",
        PoliticalLeaning.CENTER_RIGHT,
        0.35,
        ReliabilityTier.LOW,
        0.40,
        is_state_media=True,
    ),
    MediaOutletSeed(
        "english.news.cn",
        "Xinhua",
        ("xinhua", "news.cn"),
        "CN",
        PoliticalLeaning.LEFT,
        -0.50,
        ReliabilityTier.LOW,
        0.32,
        is_state_media=True,
        notes="Chinese state news agency",
    ),
    MediaOutletSeed(
        "jpost.com",
        "The Jerusalem Post",
        ("jerusalem post", "the jerusalem post"),
        "IL",
        PoliticalLeaning.CENTER_RIGHT,
        0.25,
        ReliabilityTier.HIGH,
        0.82,
    ),
    MediaOutletSeed(
        "ynetnews.com",
        "Ynetnews",
        ("ynetnews", "ynet"),
        "IL",
        PoliticalLeaning.CENTER,
        -0.05,
        ReliabilityTier.HIGH,
        0.82,
    ),
    MediaOutletSeed(
        "israelnationalnews.com",
        "Arutz Sheva (Israel National News)",
        ("israel national news",),
        "IL",
        PoliticalLeaning.RIGHT,
        0.65,
        ReliabilityTier.MEDIUM,
        0.62,
    ),
    MediaOutletSeed(
        "jns.org",
        "Jewish News Syndicate",
        ("jns",),
        "US",
        PoliticalLeaning.RIGHT,
        0.60,
        ReliabilityTier.MEDIUM,
        0.66,
    ),
    MediaOutletSeed(
        "arabnews.com",
        "Arab News",
        ("arab news",),
        "SA",
        PoliticalLeaning.CENTER_RIGHT,
        0.25,
        ReliabilityTier.MEDIUM,
        0.68,
    ),
    MediaOutletSeed(
        "middleeasteye.net",
        "Middle East Eye",
        ("middle east eye",),
        "GB",
        PoliticalLeaning.CENTER_LEFT,
        -0.30,
        ReliabilityTier.MEDIUM,
        0.70,
    ),
    MediaOutletSeed(
        "dailysabah.com",
        "Daily Sabah",
        ("daily sabah",),
        "TR",
        PoliticalLeaning.RIGHT,
        0.60,
        ReliabilityTier.LOW,
        0.45,
    ),
    MediaOutletSeed(
        "haberler.com",
        "Haberler.com",
        ("haberler",),
        "TR",
        PoliticalLeaning.CENTER,
        0.05,
        ReliabilityTier.MEDIUM,
        0.68,
    ),
    MediaOutletSeed(
        "globalnews.ca",
        "Global News",
        ("global news",),
        "CA",
        PoliticalLeaning.CENTER,
        -0.05,
        ReliabilityTier.HIGH,
        0.88,
    ),
    MediaOutletSeed(
        "cp24.com",
        "CP24",
        ("cp24",),
        "CA",
        PoliticalLeaning.CENTER,
        0.0,
        ReliabilityTier.HIGH,
        0.84,
    ),
    MediaOutletSeed(
        "theconversation.com",
        "The Conversation",
        ("the conversation",),
        "AU",
        PoliticalLeaning.CENTER_LEFT,
        -0.20,
        ReliabilityTier.HIGH,
        0.90,
    ),
    MediaOutletSeed(
        "nzherald.co.nz",
        "The New Zealand Herald",
        ("nz herald",),
        "NZ",
        PoliticalLeaning.CENTER,
        0.05,
        ReliabilityTier.HIGH,
        0.85,
    ),
    MediaOutletSeed(
        "straitstimes.com",
        "The Straits Times",
        ("straits times", "the straits times"),
        "SG",
        PoliticalLeaning.CENTER,
        0.05,
        ReliabilityTier.HIGH,
        0.84,
    ),
    MediaOutletSeed(
        "taipeitimes.com",
        "Taipei Times",
        ("taipei times",),
        "TW",
        PoliticalLeaning.CENTER_LEFT,
        -0.20,
        ReliabilityTier.HIGH,
        0.84,
    ),
    MediaOutletSeed(
        "manilatimes.net",
        "The Manila Times",
        ("manila times",),
        "PH",
        PoliticalLeaning.CENTER_RIGHT,
        0.25,
        ReliabilityTier.MEDIUM,
        0.72,
    ),
    MediaOutletSeed(
        "hindustantimes.com",
        "Hindustan Times",
        ("hindustan times",),
        "IN",
        PoliticalLeaning.CENTER,
        0.05,
        ReliabilityTier.MEDIUM,
        0.76,
    ),
    MediaOutletSeed(
        "thehindu.com",
        "The Hindu",
        ("the hindu",),
        "IN",
        PoliticalLeaning.CENTER_LEFT,
        -0.25,
        ReliabilityTier.HIGH,
        0.85,
    ),
    MediaOutletSeed(
        "economictimes.indiatimes.com",
        "The Economic Times",
        ("economic times",),
        "IN",
        PoliticalLeaning.CENTER_RIGHT,
        0.20,
        ReliabilityTier.HIGH,
        0.80,
    ),
    MediaOutletSeed(
        "moneycontrol.com",
        "Moneycontrol",
        ("moneycontrol",),
        "IN",
        PoliticalLeaning.CENTER,
        0.05,
        ReliabilityTier.HIGH,
        0.80,
    ),
    MediaOutletSeed(
        "breitbart.com",
        "Breitbart",
        ("breitbart",),
        "US",
        PoliticalLeaning.RIGHT,
        0.85,
        ReliabilityTier.LOW,
        0.38,
    ),
    MediaOutletSeed(
        "washingtonexaminer.com",
        "Washington Examiner",
        ("washington examiner",),
        "US",
        PoliticalLeaning.RIGHT,
        0.65,
        ReliabilityTier.MEDIUM,
        0.64,
    ),
    MediaOutletSeed(
        "dailycaller.com",
        "The Daily Caller",
        ("daily caller",),
        "US",
        PoliticalLeaning.RIGHT,
        0.75,
        ReliabilityTier.MEDIUM,
        0.52,
    ),
    MediaOutletSeed(
        "theepochtimes.com",
        "The Epoch Times",
        ("epoch times",),
        "US",
        PoliticalLeaning.RIGHT,
        0.80,
        ReliabilityTier.LOW,
        0.42,
    ),
    MediaOutletSeed(
        "townhall.com",
        "Townhall",
        ("townhall",),
        "US",
        PoliticalLeaning.RIGHT,
        0.80,
        ReliabilityTier.LOW,
        0.46,
    ),
    MediaOutletSeed(
        "redstate.com",
        "RedState",
        ("redstate",),
        "US",
        PoliticalLeaning.RIGHT,
        0.80,
        ReliabilityTier.LOW,
        0.48,
    ),
    MediaOutletSeed(
        "hotair.com",
        "Hot Air",
        ("hot air",),
        "US",
        PoliticalLeaning.RIGHT,
        0.70,
        ReliabilityTier.MEDIUM,
        0.56,
    ),
    MediaOutletSeed(
        "pjmedia.com",
        "PJ Media",
        ("pj media",),
        "US",
        PoliticalLeaning.RIGHT,
        0.80,
        ReliabilityTier.LOW,
        0.44,
    ),
    MediaOutletSeed(
        "zerohedge.com",
        "ZeroHedge",
        ("zerohedge",),
        "US",
        PoliticalLeaning.RIGHT,
        0.75,
        ReliabilityTier.LOW,
        0.35,
    ),
    MediaOutletSeed(
        "rawstory.com",
        "Raw Story",
        ("raw story",),
        "US",
        PoliticalLeaning.LEFT,
        -0.75,
        ReliabilityTier.MEDIUM,
        0.56,
    ),
    MediaOutletSeed(
        "thedailybeast.com",
        "The Daily Beast",
        ("daily beast", "the daily beast"),
        "US",
        PoliticalLeaning.LEFT,
        -0.65,
        ReliabilityTier.MEDIUM,
        0.64,
    ),
    MediaOutletSeed(
        "alternet.org",
        "AlterNet",
        ("alternet",),
        "US",
        PoliticalLeaning.LEFT,
        -0.80,
        ReliabilityTier.LOW,
        0.48,
    ),
    MediaOutletSeed(
        "bignewsnetwork.com",
        "Big News Network",
        ("big news network",),
        "AE",
        PoliticalLeaning.CENTER,
        0.0,
        ReliabilityTier.MEDIUM,
        0.72,
    ),
    MediaOutletSeed(
        "miragenews.com",
        "Mirage News",
        ("mirage news",),
        "AU",
        PoliticalLeaning.CENTER,
        0.0,
        ReliabilityTier.HIGH,
        0.82,
    ),
    MediaOutletSeed(
        "eurasiareview.com",
        "Eurasia Review",
        ("eurasia review",),
        "US",
        PoliticalLeaning.CENTER,
        0.0,
        ReliabilityTier.HIGH,
        0.80,
    ),
    MediaOutletSeed(
        "riotimesonline.com",
        "The Rio Times",
        ("rio times",),
        "BR",
        PoliticalLeaning.CENTER_RIGHT,
        0.25,
        ReliabilityTier.MEDIUM,
        0.70,
    ),
    MediaOutletSeed(
        "el-balad.com",
        "El-Balad",
        ("el-balad",),
        "EG",
        PoliticalLeaning.CENTER,
        0.0,
        ReliabilityTier.MEDIUM,
        0.68,
    ),
    MediaOutletSeed(
        "cedarnews.net",
        "Cedar News",
        ("cedarnews",),
        "LB",
        PoliticalLeaning.CENTER,
        0.0,
        ReliabilityTier.MEDIUM,
        0.66,
    ),
    MediaOutletSeed(
        "news.az",
        "News.Az",
        ("news.az",),
        "AZ",
        PoliticalLeaning.CENTER,
        0.05,
        ReliabilityTier.MEDIUM,
        0.68,
    ),
    MediaOutletSeed(
        "azernews.az",
        "AzerNews",
        ("azernews",),
        "AZ",
        PoliticalLeaning.CENTER,
        0.05,
        ReliabilityTier.MEDIUM,
        0.66,
    ),
    MediaOutletSeed(
        "news.yam.md",
        "Yam.md",
        ("yam.md",),
        "MD",
        PoliticalLeaning.CENTER,
        0.0,
        ReliabilityTier.MEDIUM,
        0.68,
    ),
    MediaOutletSeed(
        "espn.com",
        "ESPN",
        ("espn",),
        "US",
        PoliticalLeaning.CENTER,
        0.0,
        ReliabilityTier.HIGH,
        0.88,
    ),
)


def extract_domain(url: str | None) -> str | None:
    """Normalize a URL into its canonical lowercase host (stripping `www.`)."""
    if not url:
        return None
    raw = url.strip()
    if not raw:
        return None
    if "://" not in raw:
        raw = "https://" + raw
    try:
        host = (urlparse(raw).hostname or "").lower().strip(".")
    except ValueError:
        return None
    if not host:
        return None
    for prefix in ("www.", "m.", "amp.", "mobile."):
        host = host.removeprefix(prefix)
    return host or None


def build_outlet_lookup(
    outlets: list[MediaOutlet],
) -> tuple[dict[str, MediaOutlet], dict[str, MediaOutlet]]:
    """Build `(by_domain, by_alias)` dicts for O(1) resolution."""
    by_domain: dict[str, MediaOutlet] = {}
    by_alias: dict[str, MediaOutlet] = {}
    for o in outlets:
        dom = o.domain.lower().strip()
        by_domain[dom] = o
        by_alias[dom] = o
        by_alias[o.name.lower().strip()] = o
        if o.aliases_csv:
            for part in o.aliases_csv.split(","):
                alias = part.strip().lower()
                if alias:
                    by_alias[alias] = o
    return by_domain, by_alias


def resolve_outlet(
    url: str | None,
    publisher: str | None,
    by_domain: dict[str, MediaOutlet],
    by_alias: dict[str, MediaOutlet],
) -> MediaOutlet | None:
    """Resolve a publication URL or publisher name to a known `MediaOutlet`."""
    dom = extract_domain(url)
    if dom:
        if dom in by_domain:
            return by_domain[dom]
        # Subdomain fallback (e.g. wiadomosci.onet.pl -> onet.pl)
        parts = dom.split(".")
        for i in range(1, max(1, len(parts) - 1)):
            parent = ".".join(parts[i:])
            if parent in by_domain:
                return by_domain[parent]
    if publisher:
        pub_key = publisher.strip().lower()
        if pub_key in by_alias:
            return by_alias[pub_key]
        if pub_key in by_domain:
            return by_domain[pub_key]
    return None


def is_outlet_hidden_from_ui(outlet: MediaOutlet | None) -> bool:
    """Return True when publications from `outlet` should be stored/processed but hidden from UI.

    Unrated outlets (`reliability_tier == 'unrated'` or missing from registry) and outlets
    explicitly marked `is_filtered_out=True` are filtered out from public UI views by default.
    """
    if outlet is None:
        return True
    tier = str(getattr(outlet.reliability_tier, "value", outlet.reliability_tier))
    return bool(outlet.is_filtered_out or tier == ReliabilityTier.UNRATED.value)


def spectrum_bucket(leaning: str | None) -> str | None:
    """Map fine-grained leaning into 3 macro buckets ('left', 'center', 'right')."""
    if not leaning:
        return None
    val = leaning.lower()
    if val in {"left", "center_left"}:
        return "left"
    if val == "center":
        return "center"
    if val in {"right", "center_right"}:
        return "right"
    return None


async def seed_default_media_outlets(session: AsyncSession) -> dict[str, int]:
    """Idempotently seed starter media outlets without overwriting moderator edits."""
    now = datetime.now(UTC).replace(tzinfo=None)
    existing = {o.domain: o for o in (await session.exec(select(MediaOutlet))).all()}
    inserted = 0
    updated = 0
    preserved_verified = 0

    for seed in STARTER_MEDIA_OUTLETS:
        cur = existing.get(seed.domain)
        aliases_csv = ",".join(seed.aliases) if seed.aliases else None
        if cur is None:
            session.add(
                MediaOutlet(
                    domain=seed.domain,
                    name=seed.name,
                    aliases_csv=aliases_csv,
                    country_code=seed.country_code,
                    political_leaning=seed.leaning,
                    leaning_score=seed.leaning_score,
                    reliability_tier=seed.tier,
                    reliability_score=seed.reliability_score,
                    is_state_media=seed.is_state_media,
                    is_filtered_out=False,
                    human_verified=False,
                    notes=seed.notes or None,
                    updated_at=now,
                )
            )
            inserted += 1
        elif cur.human_verified:
            preserved_verified += 1
        else:
            cur.name = seed.name
            cur.aliases_csv = aliases_csv
            cur.country_code = seed.country_code
            cur.political_leaning = seed.leaning
            cur.leaning_score = seed.leaning_score
            cur.reliability_tier = seed.tier
            cur.reliability_score = seed.reliability_score
            cur.is_state_media = seed.is_state_media
            if seed.notes:
                cur.notes = seed.notes
            cur.updated_at = now
            session.add(cur)
            updated += 1

    await session.commit()
    return {
        "inserted": inserted,
        "updated": updated,
        "preserved_verified": preserved_verified,
        "total_registry": len(existing) + inserted,
    }


async def sync_discovered_media_outlets(
    session: AsyncSession,
    *,
    batch_size: int = 3000,
) -> dict[str, int]:
    """Discover unrated publication domains into `media_outlet` (filtered out by default) & refresh counts."""
    now = datetime.now(UTC).replace(tzinfo=None)
    outlets = list((await session.exec(select(MediaOutlet))).all())
    by_domain, by_alias = build_outlet_lookup(outlets)

    counts_by_domain: dict[str, int] = {o.domain: 0 for o in outlets}
    discovered_names: dict[str, str] = {}
    last_id = None

    while True:
        stmt = select(
            col(Entity.id),
            col(Entity.url),
            col(Entity.publisher),
        ).where(col(Entity.type) == EntityType.publication)
        if last_id is not None:
            stmt = stmt.where(col(Entity.id) > last_id)
        stmt = stmt.order_by(col(Entity.id).asc()).limit(batch_size)
        chunk = list((await session.exec(stmt)).all())
        if not chunk:
            break
        last_id = chunk[-1][0]

        for _pid, url, publisher in chunk:
            matched = resolve_outlet(url, publisher, by_domain, by_alias)
            if matched is not None:
                counts_by_domain[matched.domain] = (
                    counts_by_domain.get(matched.domain, 0) + 1
                )
                continue
            dom = extract_domain(url) or extract_domain(publisher)
            if not dom or "." not in dom or len(dom) > 155:
                continue
            counts_by_domain[dom] = counts_by_domain.get(dom, 0) + 1
            if dom not in discovered_names:
                pub_label = (publisher or "").strip()
                if (
                    pub_label
                    and pub_label.lower() not in {"rss_feed", "gdelt", "news"}
                    and len(pub_label) <= 120
                ):
                    discovered_names[dom] = pub_label
                else:
                    discovered_names[dom] = dom

        if len(chunk) < batch_size:
            break

    existing_map = {o.domain: o for o in outlets}
    discovered_inserted = 0
    counts_updated = 0

    for dom, cnt in counts_by_domain.items():
        cur = existing_map.get(dom)
        if cur is not None:
            if cur.publication_count != cnt:
                cur.publication_count = cnt
                session.add(cur)
                counts_updated += 1
        elif cnt > 0:
            session.add(
                MediaOutlet(
                    domain=dom,
                    name=discovered_names.get(dom, dom),
                    political_leaning=PoliticalLeaning.UNKNOWN,
                    leaning_score=0.0,
                    reliability_tier=ReliabilityTier.UNRATED,
                    reliability_score=0.5,
                    is_state_media=False,
                    is_filtered_out=True,
                    publication_count=cnt,
                    human_verified=False,
                    updated_at=now,
                )
            )
            discovered_inserted += 1

    await session.commit()
    return {
        "discovered_unrated_outlets": discovered_inserted,
        "outlet_counts_updated": counts_updated,
    }


async def apply_media_ratings_to_publications(
    session: AsyncSession,
    *,
    batch_size: int = 2000,
    sync_discovered: bool = True,
) -> dict[str, int]:
    """Tag `publication` entities with `media_leaning`, `media_reliability`, & `media_hidden`."""
    outlets = list((await session.exec(select(MediaOutlet))).all())
    if not outlets:
        await seed_default_media_outlets(session)
    if sync_discovered:
        await sync_discovered_media_outlets(session)
    outlets = list((await session.exec(select(MediaOutlet))).all())
    by_domain, by_alias = build_outlet_lookup(outlets)

    scanned = 0
    matched = 0
    updated = 0
    hidden_count = 0
    visible_count = 0
    last_id = None
    dialect_name = session.get_bind().dialect.name
    use_pg_bulk = dialect_name in {"cockroachdb", "postgresql"}

    while True:
        if use_pg_bulk:
            stmt = sa_select(
                col(Entity.id),
                col(Entity.url),
                col(Entity.publisher),
                col(Entity.media_leaning),
                col(Entity.media_reliability),
                col(Entity.media_hidden),
            ).where(col(Entity.type) == EntityType.publication)
            if last_id is not None:
                stmt = stmt.where(col(Entity.id) > last_id)
            stmt = stmt.order_by(col(Entity.id).asc()).limit(batch_size)
            raw_chunk = list((await session.execute(stmt)).all())
            if not raw_chunk:
                break
            last_id = raw_chunk[-1][0]
            scanned += len(raw_chunk)

            upd_ids: list[str] = []
            upd_lean: list[str | None] = []
            upd_rel: list[float | None] = []
            upd_hid: list[bool] = []
            for pid, url, publisher, cur_lean, cur_rel, cur_hid in raw_chunk:
                outlet = resolve_outlet(url, publisher, by_domain, by_alias)
                hidden = is_outlet_hidden_from_ui(outlet)
                if hidden:
                    hidden_count += 1
                else:
                    visible_count += 1
                tier_str = (
                    str(
                        getattr(
                            outlet.reliability_tier, "value", outlet.reliability_tier
                        )
                    )
                    if outlet is not None
                    else ReliabilityTier.UNRATED.value
                )
                if outlet is not None and tier_str != ReliabilityTier.UNRATED.value:
                    matched += 1
                    leaning_str: str | None = str(
                        getattr(
                            outlet.political_leaning, "value", outlet.political_leaning
                        )
                    )
                    rel_val: float | None = round(float(outlet.reliability_score), 3)
                else:
                    leaning_str = None
                    rel_val = None
                if (
                    cur_lean != leaning_str
                    or cur_rel != rel_val
                    or bool(cur_hid) != hidden
                ):
                    upd_ids.append(str(pid))
                    upd_lean.append(leaning_str)
                    upd_rel.append(rel_val)
                    upd_hid.append(hidden)
            for off in range(0, len(upd_ids), 500):
                sl = slice(off, off + 500)
                await session.execute(
                    text(
                        """
                        UPDATE entity AS e
                        SET media_leaning = u.leaning,
                            media_reliability = u.rel,
                            media_hidden = u.hidden
                        FROM unnest(
                            CAST(:ids AS uuid[]),
                            CAST(:leanings AS text[]),
                            CAST(:rels AS float8[]),
                            CAST(:hiddens AS bool[])
                        ) AS u(id, leaning, rel, hidden)
                        WHERE e.id = u.id
                        """
                    ),
                    {
                        "ids": upd_ids[sl],
                        "leanings": upd_lean[sl],
                        "rels": upd_rel[sl],
                        "hiddens": upd_hid[sl],
                    },
                )
            if upd_ids:
                await session.commit()
                updated += len(upd_ids)
            if len(raw_chunk) < batch_size:
                break
            continue

        stmt_orm = select(Entity).where(col(Entity.type) == EntityType.publication)
        if last_id is not None:
            stmt_orm = stmt_orm.where(col(Entity.id) > last_id)
        stmt_orm = stmt_orm.order_by(col(Entity.id).asc()).limit(batch_size)
        chunk = list((await session.exec(stmt_orm)).all())
        if not chunk:
            break
        last_id = chunk[-1].id
        scanned += len(chunk)

        dirty = 0
        for pub in chunk:
            outlet = resolve_outlet(pub.url, pub.publisher, by_domain, by_alias)
            hidden = is_outlet_hidden_from_ui(outlet)
            if hidden:
                hidden_count += 1
            else:
                visible_count += 1

            tier_str = (
                str(getattr(outlet.reliability_tier, "value", outlet.reliability_tier))
                if outlet is not None
                else ReliabilityTier.UNRATED.value
            )
            if outlet is not None and tier_str != ReliabilityTier.UNRATED.value:
                matched += 1
                leaning_str = str(
                    getattr(outlet.political_leaning, "value", outlet.political_leaning)
                )
                rel_val = round(float(outlet.reliability_score), 3)
            else:
                leaning_str = None
                rel_val = None

            if (
                pub.media_leaning != leaning_str
                or pub.media_reliability != rel_val
                or pub.media_hidden != hidden
            ):
                pub.media_leaning = leaning_str
                pub.media_reliability = rel_val
                pub.media_hidden = hidden
                session.add(pub)
                updated += 1
                dirty += 1
        if dirty > 0:
            await session.commit()
        if len(chunk) < batch_size:
            break

    return {
        "publications_scanned": scanned,
        "publications_matched": matched,
        "publications_updated": updated,
        "publications_visible": visible_count,
        "publications_hidden": hidden_count,
    }


async def propagate_single_outlet_to_publications(
    session: AsyncSession,
    outlet: MediaOutlet,
) -> int:
    """Immediately update `media_leaning`, `media_reliability`, & `media_hidden` for one domain's publications."""
    dom = outlet.domain.lower().strip()
    hidden = is_outlet_hidden_from_ui(outlet)
    tier_str = str(getattr(outlet.reliability_tier, "value", outlet.reliability_tier))
    if tier_str != ReliabilityTier.UNRATED.value:
        leaning_str: str | None = str(
            getattr(outlet.political_leaning, "value", outlet.political_leaning)
        )
        rel_val: float | None = round(float(outlet.reliability_score), 3)
    else:
        leaning_str = None
        rel_val = None

    # Match by URL host pattern or exact publisher name (case-insensitive)
    url_pattern = f"%{dom}%"
    pubs = list(
        (
            await session.exec(
                select(Entity)
                .where(
                    (col(Entity.type) == EntityType.publication)
                    & (
                        col(Entity.url).ilike(url_pattern)
                        | col(Entity.publisher).ilike(outlet.name)
                        | col(Entity.publisher).ilike(dom)
                    )
                )
                .limit(5000)
            )
        ).all()
    )
    by_domain, by_alias = build_outlet_lookup([outlet])
    updated = 0
    for pub in pubs:
        if resolve_outlet(pub.url, pub.publisher, by_domain, by_alias) is None:
            continue
        if (
            pub.media_leaning != leaning_str
            or pub.media_reliability != rel_val
            or pub.media_hidden != hidden
        ):
            pub.media_leaning = leaning_str
            pub.media_reliability = rel_val
            pub.media_hidden = hidden
            session.add(pub)
            updated += 1
    if updated > 0:
        await session.commit()
    return updated
