"""Bulletproof Artificial Storyline Pipeline inside `caatch-pipelines`.

Synthesizes dedicated artificial **Storyline** entities (`entity.is_parent_event = true`,
`origin = 'storyline'`) that group related leaf events without ever mutating an existing
article/event or copying clickbait headlines verbatim:

  1. Strict noise/roundup/listicle filter (`is_non_event_noise`) blocks daily digests,
     roundups, quizzes, and truncated stubs from ever becoming Storylines.
  2. Two-tier clustering:
       - Tier A (Macro Semantic Storylines): Non-chaining centroid-anchored clustering over
         active 384-dim pretrained multilingual event vectors (`min_subevents >= 3`).
       - Tier B (Per-Person Storylines): Groups each active/top person's remaining ungrouped
         events into clean artificial Storylines so the Person Detail page (which shows
         Storylines only) has complete, crisp coverage.
  3. Synthetic Title Generation (`synthesize_storyline_title`): Combines cross-cluster
     consensus entities/locations, key participating people, and a clean newsroom event
     theme taxonomy into a concise canonical title (never copying raw clickbait headlines).
  4. Simple, Concise Descriptions (`synthesize_storyline_description`): Always emits one
     plain-English factual sentence (<= 150 chars).
"""

from __future__ import annotations

import asyncio
import json
import logging
import math
import re
import time
import unicodedata
import uuid
from collections import Counter, defaultdict
from collections.abc import Awaitable, Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

import asyncpg
import numpy as np

from caatch_pipelines.embeddings import (
    EmbeddingProvider,
    format_embedding_text,
)
from caatch_pipelines.ids import connection_uuid
from caatch_pipelines.storyline_i18n import (
    DEFAULT_STORYLINE_LANGUAGE,
    SUPPORTED_STORYLINE_LOCALES,
    get_locale_pack,
    is_likely_english,
    resolve_storyline_language,
)
from caatch_pipelines.storyline_llm import (
    STORYLINE_LLM_PROMPT_VERSION,
    StorylineLLMConfig,
    StorylineNamingInput,
    StorylineNamingOutput,
    StorylineTitleProvider,
    build_storyline_llm_provider,
)

_LEADING_TAG_RE = re.compile(
    r"^(?:\[(?:zdj[eę]cia|wideo|video|live|aktualizacja|relacja|opinia|analiza)\]\s*|"
    r"(?:roundup|analysis|opinion|explainer|pilne|breaking|na\s+[zż]ywo|aktualizacja|update\s*\d*|exclusive|live|watch|direct|en\s+direct|u[zž]ivo)\s*[:.\-–—]\s*)+",
    re.IGNORECASE,
)
_TRAILING_OUTLET_RE = re.compile(
    r"\s+(?:[|\u2014\u2013«]|-(?=\s+[A-ZĄĆĘŁŃÓŚŹŻ]))\s+[^|\u2014\u2013«-]{2,48}$"
)
_TRUNCATED_END_RE = re.compile(r"(?:\u2026|\.\.\.)\s*$")
_ASCII_LETTER_RE = re.compile(r"[A-Za-z]")
_NON_ALNUM_RE = re.compile(r"[^a-z0-9]+")
_TOKEN_RE = re.compile(r"[^\W\d_][\w'-]{1,}", re.UNICODE)

# Strict filter rejecting daily roundups, digests, listicles, and non-event filler
_NON_EVENT_NOISE_RE = re.compile(
    r"(?:"
    r"^today\s+in\s+[a-z]|"
    r"\ba\s+roundup\s+of\b|"
    r"\broundup\s*[:\-–]|"
    r"^top\s+stories\s+of\b|"
    r"\byear\s+in\s+review\b|"
    r"\bmorning\s+briefing\b|"
    r"\bweekly\s+briefing\b|"
    r"\bdaily\s+briefing\b|"
    r"\bnews\s+quiz\b|"
    r"\bwordle\b|"
    r"\bhoroscope\b|"
    r"\bweather\s+forecast\b|"
    r"\bpodcast\s*[:\-–]|"
    r"\bwhat\s+to\s+know\s+about\b|"
    r"\bhere'?s\s+what\s+(?:we|you)\s+know\b|"
    r"\blive\s+updates\s*$"
    r")",
    re.IGNORECASE,
)

# Coarse macro-region map for detecting multi-continent global reach
_COUNTRY_REGION: dict[str, str] = {
    "US": "NA",
    "CA": "NA",
    "MX": "NA",
    "CU": "LATAM",
    "BR": "LATAM",
    "AR": "LATAM",
    "CO": "LATAM",
    "CL": "LATAM",
    "PE": "LATAM",
    "VE": "LATAM",
    "GB": "EU",
    "FR": "EU",
    "DE": "EU",
    "IT": "EU",
    "ES": "EU",
    "PL": "EU",
    "NL": "EU",
    "BE": "EU",
    "SE": "EU",
    "NO": "EU",
    "FI": "EU",
    "DK": "EU",
    "IE": "EU",
    "PT": "EU",
    "AT": "EU",
    "CH": "EU",
    "CZ": "EU",
    "SK": "EU",
    "HU": "EU",
    "RO": "EU",
    "BG": "EU",
    "GR": "EU",
    "UA": "EU",
    "RU": "EU",
    "LT": "EU",
    "LV": "EU",
    "EE": "EU",
    "HR": "EU",
    "RS": "EU",
    "SI": "EU",
    "TR": "MENA",
    "IL": "MENA",
    "PS": "MENA",
    "IR": "MENA",
    "SA": "MENA",
    "AE": "MENA",
    "EG": "MENA",
    "SY": "MENA",
    "IQ": "MENA",
    "LB": "MENA",
    "CN": "APAC",
    "JP": "APAC",
    "KR": "APAC",
    "IN": "APAC",
    "AU": "APAC",
    "NZ": "APAC",
    "TW": "APAC",
    "SG": "APAC",
    "ID": "APAC",
    "PK": "APAC",
    "ZA": "AFR",
    "NG": "AFR",
    "KE": "AFR",
    "ET": "AFR",
}

_COUNTRY_DISPLAY_NAME: dict[str, str] = {
    "US": "United States",
    "GB": "United Kingdom",
    "PL": "Poland",
    "DE": "Germany",
    "FR": "France",
    "IT": "Italy",
    "ES": "Spain",
    "UA": "Ukraine",
    "RU": "Russia",
    "FI": "Finland",
    "CU": "Cuba",
    "IL": "Israel",
    "TR": "Turkey",
    "CN": "China",
    "TW": "Taiwan",
    "IE": "Ireland",
    "BE": "Belgium",
    "NL": "Netherlands",
    "SE": "Sweden",
    "NO": "Norway",
    "DK": "Denmark",
    "CA": "Canada",
    "AU": "Australia",
    "JP": "Japan",
    "IN": "India",
    "BR": "Brazil",
    "IR": "Iran",
    "CZ": "Czechia",
    "SK": "Slovakia",
    "HU": "Hungary",
    "AT": "Austria",
    "CH": "Switzerland",
    "PT": "Portugal",
    "GR": "Greece",
    "RO": "Romania",
    "AL": "Albania",
    "SI": "Slovenia",
    "RS": "Serbia",
    "HR": "Croatia",
    "BG": "Bulgaria",
    "LT": "Lithuania",
    "LV": "Latvia",
    "EE": "Estonia",
    "BY": "Belarus",
    "IS": "Iceland",
    "LU": "Luxembourg",
    "MT": "Malta",
    "CY": "Cyprus",
    "BA": "Bosnia and Herzegovina",
    "ME": "Montenegro",
    "MK": "North Macedonia",
    "MD": "Moldova",
    "GE": "Georgia",
    "AM": "Armenia",
    "AZ": "Azerbaijan",
    "XK": "Kosovo",
    "VA": "Vatican",
    "MX": "Mexico",
    "AR": "Argentina",
    "CO": "Colombia",
    "CL": "Chile",
    "VE": "Venezuela",
    "ZA": "South Africa",
    "EG": "Egypt",
    "SA": "Saudi Arabia",
    "AE": "United Arab Emirates",
    "KR": "South Korea",
    "SG": "Singapore",
    "NZ": "New Zealand",
    "PK": "Pakistan",
    "ID": "Indonesia",
    "SY": "Syria",
    "LB": "Lebanon",
    "IQ": "Iraq",
}

_UPPERCASE_ACRONYMS: frozenset[str] = frozenset(
    {
        "us",
        "usa",
        "uk",
        "eu",
        "un",
        "nato",
        "cia",
        "fbi",
        "gop",
        "imf",
        "wto",
        "who",
        "ecb",
        "fed",
        "ai",
        "gdp",
        "icj",
        "icc",
        "osce",
        "mp",
        "pm",
        "ceo",
        "pis",
        "ko",
        "pap",
        "bbc",
        "sejm",
    }
)

_CANONICAL_ENTITY_ALIASES: dict[str, str] = {
    "usa": "US",
    "u.s.": "US",
    "u.s": "US",
    "united states": "US",
    "america": "US",
    "american": "US",
    "amerykanski": "US",
    "amerykanska": "US",
    "amerykanskie": "US",
    "americki": "US",
    "americaines": "US",
    "americain": "US",
    "amerikanska": "US",
    "eeuu": "US",
    "eua": "US",
    "asv": "US",
    "stany zjednoczone": "US",
    "estados unidos": "US",
    "stati uniti": "US",
    "etats-unis": "US",
    "sad": "US",
    "cuba": "Cuba",
    "kuba": "Cuba",
    "kuby": "Cuba",
    "kubie": "Cuba",
    "kube": "Cuba",
    "kubu": "Cuba",
    "kubai": "Cuba",
    "cuban": "Cuba",
    "cubain": "Cuba",
    "cubaine": "Cuba",
    "cubano": "Cuba",
    "cubana": "Cuba",
    "kubanski": "Cuba",
    "havana": "Cuba",
    "hawana": "Cuba",
    "la habana": "Cuba",
    "russia": "Russia",
    "russian": "Russia",
    "rosja": "Russia",
    "rosji": "Russia",
    "rosje": "Russia",
    "rosyjski": "Russia",
    "rosyjska": "Russia",
    "rosyjskie": "Russia",
    "rusiya": "Russia",
    "rusia": "Russia",
    "russland": "Russia",
    "russie": "Russia",
    "russisch": "Russia",
    "kremlin": "Russia",
    "kreml": "Russia",
    "kremla": "Russia",
    "finland": "Finland",
    "finnish": "Finland",
    "finlandia": "Finland",
    "finlandii": "Finland",
    "finlandie": "Finland",
    "finnland": "Finland",
    "finlande": "Finland",
    "ukraine": "Ukraine",
    "ukrainian": "Ukraine",
    "ukraina": "Ukraine",
    "ukrainy": "Ukraine",
    "ukrainie": "Ukraine",
    "ucraina": "Ukraine",
    "ukrainski": "Ukraine",
    "kijow": "Ukraine",
    "kyiv": "Ukraine",
    "kiev": "Ukraine",
    "poland": "Poland",
    "polish": "Poland",
    "polska": "Poland",
    "polski": "Poland",
    "polsce": "Poland",
    "polske": "Poland",
    "polen": "Poland",
    "pologne": "Poland",
    "polonia": "Poland",
    "israel": "Israel",
    "israeli": "Israel",
    "izrael": "Israel",
    "izraela": "Israel",
    "izraelu": "Israel",
    "turkey": "Turkey",
    "turkish": "Turkey",
    "turcja": "Turkey",
    "turcji": "Turkey",
    "turkiye": "Turkey",
    "china": "China",
    "chinese": "China",
    "chiny": "China",
    "chin": "China",
    "chine": "China",
    "chinski": "China",
    "taiwan": "Taiwan",
    "tajwan": "Taiwan",
    "tajwanie": "Taiwan",
    "tajwanu": "Taiwan",
    "iran": "Iran",
    "iranian": "Iran",
    "iranu": "Iran",
    "iranie": "Iran",
    "iranski": "Iran",
    "europe": "Europe",
    "european": "Europe",
    "europa": "Europe",
    "europie": "Europe",
    "europejski": "Europe",
    "europejska": "Europe",
    "europejskich": "Europe",
    "eu": "EU",
    "ue": "EU",
    "nato": "NATO",
    "otan": "NATO",
    "uk": "UK",
    "britain": "UK",
    "british": "UK",
    "germany": "Germany",
    "german": "Germany",
    "niemcy": "Germany",
    "niemiec": "Germany",
    "niemczech": "Germany",
    "deutschland": "Germany",
    "allemagne": "Germany",
    "france": "France",
    "french": "France",
    "francja": "France",
    "francji": "France",
    "frankreich": "France",
    "italy": "Italy",
    "italian": "Italy",
    "wlochy": "Italy",
    "wloszech": "Italy",
    "italia": "Italy",
    "italien": "Italy",
    "spain": "Spain",
    "spanish": "Spain",
    "hiszpania": "Spain",
    "hiszpanii": "Spain",
    "espana": "Spain",
    "spanien": "Spain",
    "ireland": "Ireland",
    "irish": "Ireland",
    "romania": "Romania",
    "romanian": "Romania",
    "rumunia": "Romania",
    "czechia": "Czechia",
    "czech": "Czechia",
    "czechy": "Czechia",
    "greece": "Greece",
    "greek": "Greece",
    "grecja": "Greece",
    "netherlands": "Netherlands",
    "dutch": "Netherlands",
    "holandia": "Netherlands",
    "austria": "Austria",
    "austrian": "Austria",
    "belgium": "Belgium",
    "belgian": "Belgium",
    "belgia": "Belgium",
    "portugal": "Portugal",
    "portuguese": "Portugal",
    "portugalia": "Portugal",
    "pennsylvania": "Pennsylvania",
    "california": "California",
    "oregon": "Oregon",
    "sikh temple": "Sikh Temple",
    "sikh": "Sikh Temple",
    "gaza": "Gaza",
    "syria": "Syria",
    "lebanon": "Lebanon",
    "venezuela": "Venezuela",
    "mexico": "Mexico",
    "canada": "Canada",
    "warsaw": "Warsaw",
    "brussels": "Brussels",
    "washington": "Washington",
    "moscow": "Moscow",
    "slovakia": "Slovakia",
    "hungary": "Hungary",
    "denmark": "Denmark",
    "sweden": "Sweden",
    "norway": "Norway",
    "soviet": "Soviet Union",
}

# Ordered newsroom event theme taxonomy (first strongest cross-cluster match wins)
_EVENT_THEME_TAXONOMY: tuple[tuple[str, tuple[str, ...]], ...] = (
    (
        "Military Strikes",
        (
            "strike",
            "strikes",
            "airstrike",
            "airstrikes",
            "attack",
            "attacks",
            "attacking",
            "attackerade",
            "attacco",
            "ataque",
            "ataques",
            "atak",
            "ataku",
            "ataki",
            "uderzenie",
            "nalot",
            "angriff",
            "luftangriff",
            "militarschlag",
            "frappe",
            "frappes",
            "napad",
            "uzbrukumu",
            "serangan",
            "bombing",
            "bombardement",
            "offensive",
            "military action",
        ),
    ),
    (
        "Airspace Incursion",
        (
            "airspace",
            "missile",
            "incursion",
            "violated",
            "misil",
            "rakieta",
            "przestrzen",
            "drone",
        ),
    ),
    (
        "Shooting Incident",
        ("shooting", "shot", "gunman", "gunfire", "unarmed", "wounded", "killed"),
    ),
    (
        "Cyberattacks",
        (
            "cyber",
            "cyberattack",
            "cyberattacks",
            "ransomware",
            "hack",
            "hacking",
            "breach",
        ),
    ),
    (
        "Presidential Campaign",
        (
            "president",
            "presidential",
            "election",
            "elections",
            "ballot",
            "candidate",
            "opposition",
            "wybory",
        ),
    ),
    (
        "Government Unrest",
        (
            "unrest",
            "protest",
            "protests",
            "rally",
            "demonstration",
            "coalition",
            "no-confidence",
            "impeachment",
        ),
    ),
    (
        "Ceasefire & Peace Talks",
        (
            "ceasefire",
            "truce",
            "peace",
            "negotiation",
            "negotiations",
            "talks",
            "prisoner",
            "exchange",
        ),
    ),
    (
        "Sanctions & Trade Policy",
        (
            "sanction",
            "sanctions",
            "tariff",
            "tariffs",
            "trade",
            "embargo",
            "export",
            "import",
        ),
    ),
    (
        "Diplomatic Summit",
        (
            "summit",
            "conference",
            "council",
            "treaty",
            "bilateral",
            "ministers",
            "meeting",
            "un security",
        ),
    ),
    (
        "Defense & Security Policy",
        (
            "defense",
            "defence",
            "nato",
            "security",
            "troops",
            "military",
            "deployment",
            "rearmament",
        ),
    ),
    (
        "AI & Technology Policy",
        (
            "openai",
            "chatgpt",
            "artificial intelligence",
            "semiconductor",
            "semiconductors",
            "nvidia",
            "tech giant",
            "data center",
            "data centre",
            "algorithm",
            "automation",
        ),
    ),
    (
        "Healthcare & Public Services",
        (
            "healthcare",
            "nurse",
            "nurses",
            "pielegniark",
            "pielegniarki",
            "szpital",
            "zdrowi",
            "nfz",
            "lekarz",
            "kranken",
            "sante",
            "salud",
            "nhs",
            "hospital",
        ),
    ),
    (
        "Public Health & Outbreaks",
        (
            "covid",
            "coronavirus",
            "pandemic",
            "vaccine",
            "influenza",
            "gripi",
            "outbreak",
            "epidemic",
            "public health",
            "who warning",
        ),
    ),
    (
        "Fire & Emergency Incidents",
        (
            "zagorela",
            "pozar",
            "firefighters",
            "incendie",
            "incendio",
            "brand",
            "house fire",
        ),
    ),
    (
        "Public Opinion & Polls",
        (
            "poll",
            "polls",
            "survey",
            "sondaz",
            "wyrazne dane",
            "umfrage",
            "sondage",
            "encuesta",
            "approval rating",
        ),
    ),
    (
        "Local Governance",
        (
            "ayuntamiento",
            "municipal",
            "municipality",
            "mayor",
            "samorzad",
            "burmistrz",
            "city hall",
            "local council",
        ),
    ),
    (
        "Severe Weather & Disasters",
        (
            "flood",
            "flooding",
            "earthquake",
            "wildfire",
            "hurricane",
            "storm",
            "storm warning",
            "fireworks",
            "explosion",
            "collapse",
            "disaster",
            "rescue",
        ),
    ),
    (
        "Energy & Climate Policy",
        (
            "energy",
            "pipeline",
            "nuclear",
            "renewable",
            "climate",
            "emissions",
            "oil price",
            "gas supply",
            "power grid",
            "energia",
            "klimat",
        ),
    ),
    (
        "Migration & Border Policy",
        (
            "migration",
            "migrant",
            "migrants",
            "asylum",
            "border",
            "refugee",
            "refugees",
            "deportation",
            "migracja",
            "granica",
        ),
    ),
    (
        "Crime & Policing",
        (
            "police",
            "polizei",
            "policja",
            "arrest",
            "arrested",
            "suspect",
            "murder",
            "homicide",
            "trafficking",
            "cartel",
            "terrorism",
        ),
    ),
    (
        "Foreign Affairs & Diplomacy",
        (
            "diplomatic",
            "diplomacy",
            "ambassador",
            "ambasador",
            "ambasadorem",
            "botschafter",
            "ambassadeur",
            "embajador",
            "embassy",
            "watykan",
            "vatican",
            "foreign minister",
            "geopolitical",
            "neutrality",
            "alliance",
            "allies",
            "bilateral",
            "dyplomacja",
            "oswiadczenie",
        ),
    ),
    (
        "Parliamentary & Legal Developments",
        (
            "parliament",
            "congress",
            "senate",
            "sejm",
            "bundestag",
            "congreso",
            "posel",
            "konfederacja",
            "konfederacji",
            "koalicja",
            "coalition",
            "bill",
            "law",
            "court",
            "ruling",
            "verdict",
            "trial",
            "investigation",
            "prosecutor",
            "ustawa",
            "sad",
            "trybunal",
        ),
    ),
    (
        "Economic & Fiscal Policy",
        (
            "budget",
            "inflation",
            "interest rate",
            "central bank",
            "recession",
            "economy",
            "fiscal",
            "debt",
            "tax",
            "eurozone",
            "milioane",
            "miliard",
            "gospodarka",
            "budzet",
        ),
    ),
    (
        "Royal Family Controversy",
        ("royal", "king charles", "prince harry", "palace", "monarchy", "buckingham"),
    ),
    (
        "Historical Archive Release",
        (
            "state papers",
            "archive",
            "declassified",
            "1995",
            "1990s",
            "historical",
            "gulag",
        ),
    ),
)

_TITLE_STOPWORDS: frozenset[str] = frozenset(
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
        "before",
        "about",
        "under",
        "between",
        "against",
        "amid",
        "says",
        "said",
        "say",
        "will",
        "would",
        "could",
        "should",
        "have",
        "has",
        "had",
        "been",
        "being",
        "were",
        "was",
        "are",
        "not",
        "but",
        "more",
        "most",
        "new",
        "news",
        "latest",
        "today",
        "year",
        "years",
        "what",
        "how",
        "why",
        "who",
        "when",
        "where",
        "its",
        "his",
        "her",
        "their",
        "our",
        "your",
        "they",
        "them",
        "than",
        "then",
        "also",
        "just",
        "only",
        "very",
        "here",
        "there",
        "back",
        "down",
        "out",
        "off",
        "all",
        "any",
        "some",
        "many",
        "much",
        "one",
        "two",
        "first",
        "last",
        "next",
        "now",
        "still",
        "make",
        "made",
        "take",
        "takes",
        "took",
        "give",
        "gives",
        "vow",
        "vows",
        "poses",
        "early",
        "test",
        "rare",
        "near",
        "really",
        "defiant",
        "threatens",
        "condemn",
        "sparks",
        "global",
        "world",
        "leaders",
        "people",
        "report",
        "reports",
        "story",
        "stories",
        "video",
        "watch",
        "live",
        "breaking",
        "update",
        "updates",
        "opinion",
        "analysis",
        "roundup",
        # Spanish / Portuguese stopwords
        "del",
        "para",
        "las",
        "los",
        "que",
        "con",
        "por",
        "una",
        "uno",
        "unos",
        "unas",
        "como",
        "pero",
        "mas",
        "sobre",
        "entre",
        "ante",
        "tras",
        "desde",
        "hasta",
        "esta",
        "este",
        "estos",
        "estas",
        "son",
        "fue",
        "ser",
        "hay",
        "dos",
        "nao",
        "com",
        "pelo",
        "pela",
        # German stopwords
        "der",
        "die",
        "das",
        "und",
        "auf",
        "den",
        "dem",
        "des",
        "ein",
        "eine",
        "einer",
        "einem",
        "einen",
        "mit",
        "von",
        "vom",
        "ist",
        "sind",
        "war",
        "fur",
        "fuer",
        "bei",
        "nach",
        "aus",
        "uber",
        "ueber",
        "vor",
        "zum",
        "zur",
        "als",
        "auch",
        "sich",
        "nicht",
        "noch",
        "wird",
        "hat",
        "haben",
        # French stopwords
        "les",
        "une",
        "dans",
        "pour",
        "sur",
        "avec",
        "qui",
        "est",
        "sont",
        "par",
        "pas",
        "plus",
        "tout",
        "aux",
        "ses",
        "ont",
        "etre",
        "fait",
        "apres",
        "chez",
        # Italian stopwords
        "che",
        "per",
        "della",
        "delle",
        "degli",
        "dello",
        "nel",
        "nella",
        "nelle",
        "negli",
        "alla",
        "alle",
        "agli",
        "non",
        "sono",
        "come",
        "dopo",
        "prima",
        "anche",
        # Polish / Czech stopwords
        "nie",
        "jest",
        "sie",
        "jak",
        "przez",
        "przy",
        "pod",
        "nad",
        "oraz",
        "jako",
        "tym",
        "tego",
        "ktory",
        "ktora",
        "ktore",
        "bedzie",
        "roku",
        "rok",
        "lata",
        "lat",
        "dla",
        "bez",
        "juz",
        "tylko",
        "moze",
        "jeszcze",
        "bardzo",
        "wszystko",
        "przed",
        "temu",
        "pro",
        "jsou",
        "ktery",
        # Turkish / Romanian / Albanian / Dutch / Swedish stopwords
        "bir",
        "ile",
        "icin",
        "nda",
        "nde",
        "dan",
        "haber",
        "dakika",
        "din",
        "care",
        "pentru",
        "sau",
        "mai",
        "prin",
        "fost",
        "sunt",
        "nga",
        "dhe",
        "nje",
        "van",
        "het",
        "een",
        "voor",
        "met",
        "aan",
        "door",
        "och",
        "att",
        "som",
        "med",
        "har",
        "till",
        "fran",
        "inte",
        "efter",
        "euro",
        "million",
        "millions",
        "billion",
        "milioane",
        "united",
        "states",
    }
)


@dataclass
class ParentEventGroupingStats:
    events_classified: int = 0
    parent_events_upserted: int = 0
    subevents_linked: int = 0
    person_rollups_written: int = 0


def classify_event_size(
    *,
    subevent_count: int = 0,
    mention_count: int = 0,
) -> str:
    """Classify an event's size: 'minor', 'medium', or 'major'."""
    if subevent_count >= 10 or mention_count >= 35:
        return "major"
    if subevent_count >= 4 or mention_count >= 10:
        return "medium"
    return "minor"


def classify_event_scope(
    *,
    country_codes: Sequence[str] | set[str] = (),
    cities: Sequence[str] | set[str] = (),
) -> str:
    """Classify an event's geographic scope: 'local', 'national', 'international', 'global'."""
    clean_countries = {
        str(cc).strip().upper()
        for cc in country_codes
        if cc and len(str(cc).strip()) == 2
    }
    regions = {_COUNTRY_REGION[cc] for cc in clean_countries if cc in _COUNTRY_REGION}
    if len(clean_countries) >= 4 or len(regions) >= 3:
        return "global"
    if len(clean_countries) >= 2:
        return "international"
    if len(clean_countries) == 1:
        clean_cities = {str(c).strip() for c in cities if c and str(c).strip()}
        return "local" if len(clean_cities) == 1 else "national"
    clean_cities = {str(c).strip() for c in cities if c and str(c).strip()}
    return "local" if clean_cities else "national"


def is_non_event_noise(title: str | None) -> bool:
    """Return True if a title is a daily digest/roundup/listicle/stub rather than an event."""
    raw = (title or "").strip()
    if len(raw) < 16:
        return True
    if _TRUNCATED_END_RE.search(raw):
        return True
    return bool(_NON_EVENT_NOISE_RE.search(raw))


def _is_truncated_title(title: str | None) -> bool:
    return is_non_event_noise(title)


_LATIN_TRANSLIT = str.maketrans(
    {
        "ł": "l",
        "Ł": "l",
        "đ": "d",
        "Đ": "d",
        "ø": "o",
        "Ø": "o",
        "ß": "ss",
        "æ": "ae",
        "Æ": "ae",
        "œ": "oe",
        "Œ": "oe",
    }
)


def _fold_ascii(text: str) -> str:
    return (
        unicodedata.normalize("NFKD", text.translate(_LATIN_TRANSLIT))
        .encode("ascii", "ignore")
        .decode("ascii")
        .lower()
    )


def _clean_base_title(raw: str) -> str:
    cleaned = raw.strip().strip('"').strip("'").strip("“”„")
    cleaned = _LEADING_TAG_RE.sub("", cleaned).strip()
    stripped = _TRAILING_OUTLET_RE.sub("", cleaned).strip()
    if len(stripped) >= 16:
        cleaned = stripped
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    return cleaned


def _format_topic_token(tok: str) -> str:
    low = tok.lower()
    if low in _UPPERCASE_ACRONYMS:
        return low.upper()
    if low in _CANONICAL_ENTITY_ALIASES:
        return _CANONICAL_ENTITY_ALIASES[low]
    if tok.isupper() and len(tok) <= 4:
        return tok
    return tok[0].upper() + tok[1:]


def _extract_geo_entities(text: str) -> list[str]:
    found: list[str] = []
    seen: set[str] = set()
    # Preserve case-sensitive uppercase "US" (avoids matching lowercase English pronoun "us")
    if re.search(r"\b(?:US|U\.S\.A?\.?)\b", text):
        found.append("US")
        seen.add("US")
    folded = _fold_ascii(text)
    # Multi-word aliases first
    for alias, canonical in (
        ("united states", "US"),
        ("stany zjednoczone", "US"),
        ("estados unidos", "US"),
        ("stati uniti", "US"),
        ("sikh temple", "Sikh Temple"),
        ("king charles", "UK"),
        ("soviet union", "Soviet Union"),
    ):
        if alias in folded and canonical not in seen:
            found.append(canonical)
            seen.add(canonical)
    for tok in re.findall(r"[a-z]+", folded):
        mapped = _CANONICAL_ENTITY_ALIASES.get(tok)
        if mapped and mapped not in seen:
            found.append(mapped)
            seen.add(mapped)
    return found


def synthesize_storyline_title(
    members: Sequence[dict[str, Any]],
    *,
    top_person_names: Sequence[str] = (),
    modal_country_code: str | None = None,
    earliest: datetime | None = None,
    target_language: str = DEFAULT_STORYLINE_LANGUAGE,
) -> str:
    """Synthesize a clean artificial Storyline title unified to `target_language` (default: English)."""
    lang = resolve_storyline_language(target_language)
    pack = get_locale_pack(lang)
    if not members:
        return pack.developing_fallback

    cleaned_titles = [
        _clean_base_title(str(m.get("name") or ""))
        for m in members
        if str(m.get("name") or "").strip()
    ]
    if not cleaned_titles:
        return pack.developing_fallback

    # Single-event artificial Storyline: keep crisp English headline ONLY when already English
    # and target language is English; otherwise synthesize a unified target-language topic title!
    if len(members) == 1:
        base = cleaned_titles[0]
        if lang == "en" and is_likely_english(base):
            for sep in (" — ", " – ", " - ", " | ", ": "):
                if sep in base:
                    left, right = base.split(sep, 1)
                    if 18 <= len(left.strip()) <= 68:
                        base = left.strip()
                        break
                    if 18 <= len(right.strip()) <= 68 and len(left.strip()) < 18:
                        base = right.strip()
                        break
            if len(base) > 76:
                base = base[:73].rsplit(" ", 1)[0].rstrip(",;:-")
            if earliest is not None and earliest.year < datetime.now(UTC).year - 1:
                yr = str(earliest.year)
                if yr not in base:
                    base = f"{base} ({yr})"
            return base

        # Non-English headline (or non-English target locale): synthesize cleanly via locale pack
        geos = _extract_geo_entities(base)[:2]
        folded = _fold_ascii(base)
        words_set = set(re.findall(r"[a-z0-9]+", folded))
        matched_theme: str | None = None
        for theme_label, keywords in _EVENT_THEME_TAXONOMY:
            if any((kw in folded if " " in kw else kw in words_set) for kw in keywords):
                matched_theme = theme_label
                break
        lead_person = (
            top_person_names[0].strip()
            if top_person_names and top_person_names[0].strip()
            else None
        )
        loc_geos = [pack.localize_geo(g) for g in geos]
        loc_theme = pack.localize_theme(matched_theme) if matched_theme else None
        modal_geo = (
            pack.localize_geo(_COUNTRY_DISPLAY_NAME[modal_country_code])
            if modal_country_code and modal_country_code in _COUNTRY_DISPLAY_NAME
            else None
        )

        if len(loc_geos) == 2 and loc_theme:
            title = f"{loc_geos[0]}–{loc_geos[1]} {loc_theme}"
        elif len(loc_geos) == 1 and loc_theme and lead_person:
            sep = " — " if "&" in loc_theme else " & "
            title = f"{loc_geos[0]}: {lead_person}{sep}{loc_theme}"
        elif len(loc_geos) == 1 and loc_theme:
            title = f"{loc_geos[0]} {loc_theme}"
        elif modal_geo and lead_person and loc_theme:
            sep = " — " if "&" in loc_theme else " & "
            title = f"{modal_geo}: {lead_person}{sep}{loc_theme}"
        elif lead_person and loc_theme:
            title = f"{lead_person}: {loc_theme}"
        elif modal_geo and loc_theme:
            title = f"{modal_geo} {loc_theme}"
        elif len(loc_geos) == 2:
            title = f"{loc_geos[0]}–{loc_geos[1]} {pack.developments_word}"
        elif modal_geo and lead_person:
            title = f"{modal_geo}: {lead_person} {pack.developments_word}"
        elif loc_geos and lead_person:
            title = f"{loc_geos[0]}: {lead_person} {pack.developments_word}"
        elif lead_person:
            title = f"{lead_person}: {pack.key_developments_suffix}"
        elif loc_geos:
            title = f"{loc_geos[0]} {pack.political_regional_suffix}"
        elif modal_geo:
            title = f"{modal_geo} {pack.political_regional_suffix}"
        else:
            title = pack.regional_political_fallback

        if earliest is not None and earliest.year < datetime.now(UTC).year - 1:
            yr = str(earliest.year)
            if yr not in title:
                title = f"{title} ({yr})"
        if len(title) > 78:
            title = title[:75].rsplit(" ", 1)[0].rstrip(",;:-")
        return title or pack.developing_fallback

    # Multi-event Storyline: synthesize strictly from cross-cluster canonical entities + theme
    # localized into `target_language` (never leaking untranslated foreign tokens!).
    entity_df: Counter[str] = Counter()
    theme_df: Counter[str] = Counter()

    for raw_t in cleaned_titles:
        folded = _fold_ascii(raw_t)
        for geo in _extract_geo_entities(raw_t):
            entity_df[geo] += 1

        words_set = set(re.findall(r"[a-z0-9]+", folded))
        for theme_label, keywords in _EVENT_THEME_TAXONOMY:
            if any((kw in folded if " " in kw else kw in words_set) for kw in keywords):
                theme_df[theme_label] += 1

    n = len(cleaned_titles)
    min_support = max(2, math.ceil(n * 0.18))

    top_geos = [g for g, cnt in entity_df.most_common(4) if cnt >= min_support]
    if not top_geos and entity_df:
        top_geos = [entity_df.most_common(1)[0][0]]
    if len(top_geos) >= 2 and "Europe" in top_geos and len(top_geos) > 2:
        top_geos = [g for g in top_geos if g != "Europe"]
    top_geos = top_geos[:2]

    best_theme: str | None = None
    if theme_df:
        cand_theme, cand_cnt = theme_df.most_common(1)[0]
        if cand_cnt >= max(2, math.ceil(n * 0.20)):
            best_theme = cand_theme

    lead_person_m: str | None = None
    if top_person_names:
        cand_p = top_person_names[0].strip()
        surname = _fold_ascii(cand_p.split()[-1]) if cand_p else ""
        if surname and len(surname) >= 4:
            p_hits = sum(1 for t in cleaned_titles if surname in _fold_ascii(t))
            if p_hits >= max(2, math.ceil(n * 0.28)):
                lead_person_m = cand_p

    loc_geos = [pack.localize_geo(g) for g in top_geos]
    loc_theme = pack.localize_theme(best_theme) if best_theme else None
    modal_geo = (
        pack.localize_geo(_COUNTRY_DISPLAY_NAME[modal_country_code])
        if modal_country_code and modal_country_code in _COUNTRY_DISPLAY_NAME
        else None
    )

    if len(loc_geos) == 2 and loc_theme:
        if top_geos[1] in {"Sikh Temple"}:
            subject = f"{loc_geos[0]} {loc_geos[1]}"
        else:
            subject = f"{loc_geos[0]}–{loc_geos[1]}"
        title = f"{subject} {loc_theme}"
    elif len(loc_geos) == 1 and loc_theme:
        geo0 = loc_geos[0]
        if lead_person_m and best_theme in {
            "Presidential Campaign",
            "Government Unrest",
            "Parliamentary & Legal Developments",
            "Diplomatic Summit",
            "Foreign Affairs & Diplomacy",
            "Healthcare & Public Services",
            "Public Opinion & Polls",
        }:
            sep = " — " if "&" in loc_theme else " & "
            title = f"{geo0}: {lead_person_m}{sep}{loc_theme}"
        else:
            title = f"{geo0} {loc_theme}"
    elif loc_theme:
        if lead_person_m:
            title = f"{lead_person_m}: {loc_theme}"
        elif earliest is not None and best_theme == "Cyberattacks":
            title = f"{earliest.year} {pack.major_prefix} {loc_theme}"
        elif modal_geo:
            title = f"{modal_geo} {loc_theme}"
        else:
            title = f"{pack.major_prefix} {loc_theme}"
    elif len(loc_geos) >= 2:
        title = f"{loc_geos[0]}–{loc_geos[1]} {pack.developments_word}"
    elif lead_person_m and loc_geos:
        title = f"{loc_geos[0]}: {lead_person_m} {pack.developments_word}"
    elif lead_person_m:
        title = f"{lead_person_m}: {pack.key_developments_suffix}"
    elif loc_geos:
        title = f"{loc_geos[0]} {pack.political_regional_suffix}"
    elif modal_geo:
        title = f"{modal_geo} {pack.regional_developments_suffix}"
    else:
        title = pack.regional_political_fallback

    title = re.sub(r"\s+", " ", title).strip(" '-–—:")
    if len(title) > 78:
        title = title[:75].rsplit(" ", 1)[0].rstrip(",;:-")
    return title or pack.developing_fallback


def select_parent_medoid_title(
    members: Sequence[dict[str, Any]],
    centroid_sims: Sequence[float],
) -> str:
    """Backward-compatible wrapper returning a clean synthetic Storyline title."""
    _ = centroid_sims
    return synthesize_storyline_title(members)


def _first_clean_sentence(text: str | None, max_len: int = 140) -> str | None:
    if not text:
        return None
    clean = re.sub(r"\s+", " ", text).strip()
    if len(clean) < 18:
        return None
    if clean.lower().startswith("public figure mentioned in"):
        return None
    if _TRUNCATED_END_RE.search(clean) and len(clean) > max_len:
        return None
    sent = re.split(r"(?<=[.!?])\s+", clean, maxsplit=1)[0].strip()
    if len(sent) > max_len:
        sent = sent[: max_len - 1].rsplit(" ", 1)[0].rstrip(",;:- ") + "."
    if not sent.endswith((".", "!", "?")):
        sent += "."
    return sent


def build_parent_description(
    *,
    size: str,
    scope: str,
    subevent_count: int,
    country_count: int,
    top_person_names: Sequence[str],
    modal_country_name: str | None = None,
    single_event_description: str | None = None,
    earliest: datetime | None = None,
    target_language: str = DEFAULT_STORYLINE_LANGUAGE,
) -> str:
    """Build a simple, concise 1-sentence Storyline description unified to `target_language`."""
    lang = resolve_storyline_language(target_language)
    pack = get_locale_pack(lang)
    if subevent_count <= 1 and lang == "en":
        clean_single = _first_clean_sentence(single_event_description, max_len=140)
        if clean_single and is_likely_english(clean_single):
            return clean_single
    return pack.format_description(
        size=size,
        scope=scope,
        subevent_count=subevent_count,
        country_count=country_count,
        top_person_names=tuple(top_person_names),
        modal_country_name=modal_country_name,
        earliest_label=earliest.strftime("%b %Y") if earliest else None,
    )


def build_storyline_i18n_json(
    members: Sequence[dict[str, Any]],
    *,
    size: str,
    scope: str,
    country_count: int,
    top_person_names: Sequence[str],
    modal_country_code: str | None = None,
    modal_country_name: str | None = None,
    single_event_description: str | None = None,
    earliest: datetime | None = None,
    primary_language: str = DEFAULT_STORYLINE_LANGUAGE,
    primary_title: str | None = None,
    primary_description: str | None = None,
) -> str:
    """Generate multi-language JSON (`{"en": {...}, "pl": {...}}`) for future localized UIs."""
    primary = resolve_storyline_language(primary_language)
    locales: dict[str, dict[str, str]] = {}
    for code in SUPPORTED_STORYLINE_LOCALES:
        if code == primary and primary_title and primary_description:
            locales[code] = {"name": primary_title, "description": primary_description}
        else:
            t_loc = synthesize_storyline_title(
                members,
                top_person_names=top_person_names,
                modal_country_code=modal_country_code,
                earliest=earliest,
                target_language=code,
            )
            d_loc = build_parent_description(
                size=size,
                scope=scope,
                subevent_count=len(members),
                country_count=country_count,
                top_person_names=top_person_names,
                modal_country_name=modal_country_name,
                single_event_description=single_event_description,
                earliest=earliest,
                target_language=code,
            )
            locales[code] = {"name": t_loc, "description": d_loc}
    return json.dumps(locales, ensure_ascii=False)


def _event_geo_set(ev: dict[str, Any]) -> set[str]:
    blob = f"{ev.get('name') or ''} {ev.get('description') or ''}"
    return set(_extract_geo_entities(blob))


def cluster_active_events_to_parents(
    events: Sequence[dict[str, Any]],
    vectors: np.ndarray,
    *,
    min_subevents: int = 3,
    similarity_threshold: float = 0.66,
    cross_lingual_threshold: float = 0.58,
    centroid_merge_threshold: float = 0.72,
    cross_lingual_merge_threshold: float = 0.60,
    cross_lingual_absorb_threshold: float = 0.52,
    max_time_gap_hours: float = 96.0,
) -> list[list[int]]:
    """Cluster active leaf events across ALL languages into unified Storylines.

    Combines pretrained 384-dim multilingual cosine similarity with canonical cross-lingual
    entity grounding (e.g. Polish 'Kuba'/'USA', German 'Kuba'/'US-Luftangriff', Spanish
    'Cuba'/'EE.UU.', French 'Cuba'/'américaines', English 'Cuba'/'US') so international
    coverage in different languages merges into the same Storyline without chaining.
    """
    n = len(events)
    if n < min_subevents or vectors.shape[0] != n:
        return []

    eligible = np.array(
        [not is_non_event_noise(str(e.get("name") or "")) for e in events],
        dtype=bool,
    )
    timestamps: list[datetime | None] = [
        e.get("occurred_at") or e.get("published_at") or e.get("ingested_at")
        for e in events
    ]
    event_geos: list[set[str]] = [_event_geo_set(e) for e in events]
    event_ccs: list[str] = [
        str(e.get("country_code") or "").strip().upper() for e in events
    ]

    sim_matrix = vectors @ vectors.T
    visited = np.zeros(n, dtype=bool)
    raw_clusters: list[list[int]] = []
    seed_min = max(2, min(3, min_subevents))
    min_cand_floor = min(similarity_threshold, cross_lingual_threshold)

    for i in range(n):
        if visited[i] or not eligible[i]:
            continue
        ts_i = timestamps[i]
        geos_i = event_geos[i]
        cc_i = event_ccs[i]
        cands = np.flatnonzero(
            (sim_matrix[i] >= min_cand_floor) & (~visited) & eligible
        )
        if cands.size < seed_min:
            continue

        in_window: list[int] = []
        for j in cands.tolist():
            s_ij = float(sim_matrix[i, j])
            is_cross_lingual_grounded = bool(
                geos_i
                and event_geos[j]
                and (geos_i & event_geos[j])
                and (cc_i != event_ccs[j] or len(geos_i & event_geos[j]) >= 2)
            )
            if s_ij < similarity_threshold and not is_cross_lingual_grounded:
                continue
            ts_j = timestamps[j]
            if (
                ts_i is not None
                and ts_j is not None
                and abs((ts_j - ts_i).total_seconds()) / 3600.0 > max_time_gap_hours
            ):
                continue
            in_window.append(int(j))
        if len(in_window) < seed_min:
            continue

        cent = vectors[in_window].mean(axis=0)
        norm = float(np.linalg.norm(cent))
        if norm <= 0.0:
            continue
        cent = cent / norm
        cent_sims = vectors[in_window] @ cent
        cl_geo_counts: Counter[str] = Counter()
        for idx_m in in_window:
            for g in event_geos[idx_m]:
                cl_geo_counts[g] += 1
        cl_top_geos = {
            g
            for g, cnt in cl_geo_counts.most_common(3)
            if cnt >= max(2, len(in_window) // 4)
        }
        members = [
            in_window[k]
            for k in range(len(in_window))
            if float(cent_sims[k]) >= similarity_threshold - 0.04
            or (
                float(cent_sims[k]) >= cross_lingual_absorb_threshold
                and bool(cl_top_geos & event_geos[in_window[k]])
            )
        ]
        if len(members) >= seed_min:
            for m in members:
                visited[m] = True
            raw_clusters.append(members)

    if not raw_clusters:
        return []

    def _cluster_primary_geos(indices: Sequence[int]) -> set[str]:
        cnt: Counter[str] = Counter()
        for idx_m in indices:
            for g in event_geos[idx_m]:
                cnt[g] += 1
        min_sup = max(2, math.ceil(len(indices) * 0.25))
        return {g for g, c in cnt.most_common(3) if c >= min_sup}

    centroids: list[np.ndarray] = []
    cluster_times: list[datetime | None] = []
    cluster_geos: list[set[str]] = []
    for cl in raw_clusters:
        c = vectors[cl].mean(axis=0)
        norm = float(np.linalg.norm(c))
        centroids.append(c / norm if norm > 0.0 else c)
        valid_ts = [timestamps[m] for m in cl if timestamps[m] is not None]
        if valid_ts:
            valid_ts.sort()
            cluster_times.append(valid_ts[len(valid_ts) // 2])
        else:
            cluster_times.append(None)
        cluster_geos.append(_cluster_primary_geos(cl))

    # Pass 2: Greedy centroid-anchored cross-lingual merge (unifies language-split clusters!)
    order_desc = sorted(
        range(len(raw_clusters)), key=lambda idx: len(raw_clusters[idx]), reverse=True
    )
    merged_list: list[list[int]] = []
    merged_centroids: list[np.ndarray] = []
    merged_times: list[datetime | None] = []
    merged_geos: list[set[str]] = []
    for idx in order_desc:
        cl = raw_clusters[idx]
        c_vec = centroids[idx]
        t_cl = cluster_times[idx]
        g_cl = cluster_geos[idx]
        best_group = -1
        best_sim = -1.0
        for g_idx, g_cent in enumerate(merged_centroids):
            sim = float(np.dot(c_vec, g_cent))
            shared_geos = g_cl & merged_geos[g_idx]
            req_sim = (
                cross_lingual_merge_threshold
                if shared_geos
                else centroid_merge_threshold
            )
            if sim < req_sim or sim <= best_sim:
                continue
            tg = merged_times[g_idx]
            if (
                t_cl is not None
                and tg is not None
                and abs((t_cl - tg).total_seconds()) / 3600.0 > max_time_gap_hours
            ):
                continue
            best_sim = sim
            best_group = g_idx
        if best_group >= 0:
            merged_list[best_group].extend(cl)
            uniq = sorted(set(merged_list[best_group]))
            merged_list[best_group] = uniq
            new_c = vectors[uniq].mean(axis=0)
            norm = float(np.linalg.norm(new_c))
            merged_centroids[best_group] = new_c / norm if norm > 0.0 else new_c
            merged_geos[best_group] = _cluster_primary_geos(uniq)
        else:
            merged_list.append(sorted(set(cl)))
            merged_centroids.append(c_vec)
            merged_times.append(t_cl)
            merged_geos.append(set(g_cl))

    # Pass 3: Cross-lingual absorption of remaining eligible events into Storyline centroids
    absorb_threshold = min(similarity_threshold, centroid_merge_threshold)
    clustered_indices: set[int] = {m for members in merged_list for m in members}
    if merged_centroids:
        m_cent_mat = np.asarray(merged_centroids, dtype=np.float32)
        for idx in range(n):
            if idx in clustered_indices or not eligible[idx]:
                continue
            sims_to_cl = m_cent_mat @ vectors[idx]
            best_cl = int(np.argmax(sims_to_cl))
            best_s = float(sims_to_cl[best_cl])
            shared_g = bool(event_geos[idx] & merged_geos[best_cl])
            req_abs = cross_lingual_absorb_threshold if shared_g else absorb_threshold
            if best_s < req_abs:
                continue
            t_ev = timestamps[idx]
            t_cl = merged_times[best_cl]
            if (
                t_ev is not None
                and t_cl is not None
                and abs((t_ev - t_cl).total_seconds()) / 3600.0 > max_time_gap_hours
            ):
                continue
            merged_list[best_cl].append(idx)
            clustered_indices.add(idx)

    # Final cohesion prune (retaining entity-grounded cross-lingual members cleanly)
    cohesion_floor = absorb_threshold - 0.04
    cross_cohesion_floor = cross_lingual_absorb_threshold - 0.02
    final_clusters: list[list[int]] = []
    for members in merged_list:
        uniq = sorted(set(members))
        if len(uniq) < min_subevents:
            continue
        cl_geos = _cluster_primary_geos(uniq)
        cent = vectors[uniq].mean(axis=0)
        norm = float(np.linalg.norm(cent))
        if norm > 0.0:
            cent = cent / norm
            sims = vectors[uniq] @ cent
            pruned = [
                uniq[k]
                for k in range(len(uniq))
                if float(sims[k]) >= cohesion_floor
                or (
                    float(sims[k]) >= cross_cohesion_floor
                    and bool(cl_geos & event_geos[uniq[k]])
                )
            ]
        else:
            pruned = uniq
        if len(pruned) >= min_subevents:
            final_clusters.append(pruned)

    final_clusters.sort(key=len, reverse=True)
    return final_clusters


def _lexical_tokens(title: str) -> set[str]:
    return {
        _fold_ascii(t).strip("'-")
        for t in _TOKEN_RE.findall(_clean_base_title(title))
        if len(t) >= 4 and _fold_ascii(t).strip("'-") not in _TITLE_STOPWORDS
    }


def cluster_person_leaf_events_multilingual(
    events: Sequence[dict[str, Any]],
    vectors_by_id: dict[Any, np.ndarray] | None = None,
    *,
    min_cosine: float = 0.62,
    cross_lingual_cosine: float = 0.54,
    min_jaccard: float = 0.34,
    max_gap_days: float = 21.0,
) -> list[list[int]]:
    """Group a person's remaining leaf events across ALL languages using 384-dim embeddings + lexical fallback."""
    vecs_map = vectors_by_id or {}
    groups: list[list[int]] = []
    group_tokens: list[set[str]] = []
    group_geos: list[set[str]] = []
    group_vecs: list[list[np.ndarray]] = []
    group_centroids: list[np.ndarray | None] = []
    group_times: list[datetime | None] = []

    for idx, ev in enumerate(events):
        title = str(ev.get("name") or "")
        if is_non_event_noise(title):
            continue
        toks = _lexical_tokens(title)
        geos = _event_geo_set(ev)
        ev_vec = vecs_map.get(ev.get("id"))
        if ev_vec is None:
            ev_vec = vecs_map.get(str(ev.get("id")))
        ts = ev.get("occurred_at") or ev.get("published_at") or ev.get("ingested_at")

        best_g = -1
        best_score = -1.0
        for g_idx in range(len(groups)):
            gt = group_times[g_idx]
            if (
                ts is not None
                and gt is not None
                and abs((ts - gt).total_seconds()) / 86400.0 > max_gap_days
            ):
                continue

            matched_score = -1.0
            g_cent = group_centroids[g_idx]
            if (
                ev_vec is not None
                and g_cent is not None
                and ev_vec.shape == g_cent.shape
            ):
                cos_val = float(np.dot(ev_vec, g_cent))
                shared_g = bool(geos & group_geos[g_idx])
                req_cos = cross_lingual_cosine if shared_g else min_cosine
                if cos_val >= req_cos:
                    matched_score = cos_val

            if matched_score < 0.0 and toks and group_tokens[g_idx]:
                inter = len(toks & group_tokens[g_idx])
                if inter >= 2:
                    union = len(toks | group_tokens[g_idx])
                    jac = inter / union if union else 0.0
                    if jac >= min_jaccard:
                        matched_score = jac

            if matched_score > best_score:
                best_score = matched_score
                best_g = g_idx

        if best_g >= 0:
            groups[best_g].append(idx)
            group_tokens[best_g].update(toks)
            group_geos[best_g].update(geos)
            if ev_vec is not None:
                group_vecs[best_g].append(ev_vec)
                c = np.mean(group_vecs[best_g], axis=0)
                nrm = float(np.linalg.norm(c))
                group_centroids[best_g] = (c / nrm) if nrm > 0.0 else c
        else:
            groups.append([idx])
            group_tokens.append(set(toks))
            group_geos.append(set(geos))
            if ev_vec is not None:
                group_vecs.append([ev_vec])
                group_centroids.append(ev_vec)
            else:
                group_vecs.append([])
                group_centroids.append(None)
            group_times.append(ts)
    return groups


def cluster_person_leaf_events_lexical(
    events: Sequence[dict[str, Any]],
    *,
    min_jaccard: float = 0.34,
    max_gap_days: float = 21.0,
) -> list[list[int]]:
    """Backward-compatible wrapper for lexical per-person Storyline grouping."""
    return cluster_person_leaf_events_multilingual(
        events,
        vectors_by_id=None,
        min_jaccard=min_jaccard,
        max_gap_days=max_gap_days,
    )


def _deterministic_storyline_id(
    title: str, ref_time: datetime, salt: str = ""
) -> uuid.UUID:
    day_bucket = ref_time.replace(tzinfo=None).toordinal() // 5
    folded = _fold_ascii(title)
    slug = _NON_ALNUM_RE.sub("_", folded).strip("_")[:56] or "storyline"
    key = (
        f"caatch:storyline:{day_bucket}:{slug}:{salt}"
        if salt
        else f"caatch:storyline:{day_bucket}:{slug}"
    )
    return uuid.uuid5(uuid.NAMESPACE_URL, key)


async def _upsert_storyline_cluster(
    conn: asyncpg.Connection,
    *,
    storyline_id: uuid.UUID,
    title: str,
    description: str,
    modal_cc: str | None,
    modal_cn: str | None,
    earliest: datetime,
    latest: datetime,
    now: datetime,
    members: Sequence[dict[str, Any]],
    total_mentions: int,
    p_size: str,
    p_scope: str,
    parent_rel: float,
    ranked_people: Sequence[tuple[uuid.UUID, dict[str, Any]]],
    centroid: np.ndarray | None,
    event_vector_version: str,
    i18n_json: str | None = None,
    has_i18n_col: bool = False,
) -> tuple[int, set[uuid.UUID]]:
    """Persist one artificial Storyline entity, PART_OF links, and Person ATTENDED rollups."""
    if has_i18n_col:
        await conn.execute(
            """
            INSERT INTO entity (
                id, type, name, description, country_code, country_name,
                occurred_at, ended_at, ingested_at, origin,
                connection_count, relevance_score,
                is_parent_event, parent_event_id, event_size, event_scope, subevent_count, i18n_json
            )
            VALUES (
                $1, 'event', $2, $3, $4, $5,
                $6, $7, $8, 'storyline',
                $9, $10,
                true, NULL, $11, $12, $13, $14
            )
            ON CONFLICT (id) DO UPDATE SET
                name = CASE
                    WHEN entity.origin = 'manual' OR EXCLUDED.subevent_count < entity.subevent_count
                    THEN entity.name ELSE EXCLUDED.name
                END,
                description = CASE
                    WHEN entity.origin = 'manual' OR EXCLUDED.subevent_count < entity.subevent_count
                    THEN entity.description ELSE EXCLUDED.description
                END,
                i18n_json = CASE
                    WHEN entity.origin = 'manual' OR EXCLUDED.subevent_count < entity.subevent_count
                    THEN entity.i18n_json ELSE COALESCE(EXCLUDED.i18n_json, entity.i18n_json)
                END,
                country_code = COALESCE(EXCLUDED.country_code, entity.country_code),
                country_name = COALESCE(EXCLUDED.country_name, entity.country_name),
                occurred_at = LEAST(COALESCE(entity.occurred_at, EXCLUDED.occurred_at), EXCLUDED.occurred_at),
                ended_at = GREATEST(COALESCE(entity.ended_at, EXCLUDED.ended_at), EXCLUDED.ended_at),
                connection_count = GREATEST(entity.connection_count, EXCLUDED.connection_count),
                relevance_score = GREATEST(entity.relevance_score, EXCLUDED.relevance_score),
                is_parent_event = true,
                event_size = CASE
                    WHEN EXCLUDED.subevent_count < entity.subevent_count THEN entity.event_size
                    ELSE EXCLUDED.event_size
                END,
                event_scope = CASE
                    WHEN EXCLUDED.subevent_count < entity.subevent_count THEN entity.event_scope
                    ELSE EXCLUDED.event_scope
                END,
                subevent_count = GREATEST(entity.subevent_count, EXCLUDED.subevent_count)
            """,
            storyline_id,
            title,
            description,
            modal_cc,
            modal_cn,
            earliest,
            latest,
            now,
            len(members) + total_mentions,
            parent_rel,
            p_size,
            p_scope,
            len(members),
            i18n_json,
        )
    else:
        await conn.execute(
            """
            INSERT INTO entity (
                id, type, name, description, country_code, country_name,
                occurred_at, ended_at, ingested_at, origin,
                connection_count, relevance_score,
                is_parent_event, parent_event_id, event_size, event_scope, subevent_count
            )
            VALUES (
                $1, 'event', $2, $3, $4, $5,
                $6, $7, $8, 'storyline',
                $9, $10,
                true, NULL, $11, $12, $13
            )
            ON CONFLICT (id) DO UPDATE SET
                name = CASE
                    WHEN entity.origin = 'manual' OR EXCLUDED.subevent_count < entity.subevent_count
                    THEN entity.name ELSE EXCLUDED.name
                END,
                description = CASE
                    WHEN entity.origin = 'manual' OR EXCLUDED.subevent_count < entity.subevent_count
                    THEN entity.description ELSE EXCLUDED.description
                END,
                country_code = COALESCE(EXCLUDED.country_code, entity.country_code),
                country_name = COALESCE(EXCLUDED.country_name, entity.country_name),
                occurred_at = LEAST(COALESCE(entity.occurred_at, EXCLUDED.occurred_at), EXCLUDED.occurred_at),
                ended_at = GREATEST(COALESCE(entity.ended_at, EXCLUDED.ended_at), EXCLUDED.ended_at),
                connection_count = GREATEST(entity.connection_count, EXCLUDED.connection_count),
                relevance_score = GREATEST(entity.relevance_score, EXCLUDED.relevance_score),
                is_parent_event = true,
                event_size = CASE
                    WHEN EXCLUDED.subevent_count < entity.subevent_count THEN entity.event_size
                    ELSE EXCLUDED.event_size
                END,
                event_scope = CASE
                    WHEN EXCLUDED.subevent_count < entity.subevent_count THEN entity.event_scope
                    ELSE EXCLUDED.event_scope
                END,
                subevent_count = GREATEST(entity.subevent_count, EXCLUDED.subevent_count)
            """,
            storyline_id,
            title,
            description,
            modal_cc,
            modal_cn,
            earliest,
            latest,
            now,
            len(members) + total_mentions,
            parent_rel,
            p_size,
            p_scope,
            len(members),
        )

    if centroid is not None and centroid.size > 0:
        cent_rounded = [round(float(x), 5) for x in centroid.tolist()]
        await conn.execute(
            """
            INSERT INTO entity_vector
                (entity_id, vector_dim, vector_json, norm, feature_count, vector_version, updated_at)
            VALUES ($1, $2, $3, 1.0, $4, $5, $6)
            ON CONFLICT (entity_id) DO UPDATE SET
                vector_dim = EXCLUDED.vector_dim,
                vector_json = EXCLUDED.vector_json,
                norm = 1.0,
                feature_count = EXCLUDED.feature_count,
                vector_version = EXCLUDED.vector_version,
                updated_at = EXCLUDED.updated_at
            """,
            storyline_id,
            len(cent_rounded),
            json.dumps(cent_rounded),
            len(members),
            event_vector_version,
            now,
        )

    child_ids = [m["id"] for m in members]
    await conn.execute(
        "UPDATE entity SET parent_event_id = $1 WHERE id = ANY($2::uuid[])",
        storyline_id,
        child_ids,
    )
    part_of_cids = [
        uuid.UUID(connection_uuid(str(cid), str(storyline_id), "PART_OF", None, None))
        for cid in child_ids
    ]
    part_of_effs = [m["occurred_at"] or m["published_at"] or earliest for m in members]
    await conn.execute(
        """
        INSERT INTO connection
            (id, source_id, target_id, source_type, target_type, effective_at,
             label, description, origin, freshness, weight, smart_rank_score, weight_updated_at)
        SELECT u.cid, u.src, $4::uuid, 'event', 'event', u.eff,
               'PART_OF', 'Grouped into storyline', 'storyline', 1.0, 1.0, 0.0, $5::timestamp
        FROM unnest($1::uuid[], $2::uuid[], $3::timestamp[]) AS u(cid, src, eff)
        ON CONFLICT (id) DO NOTHING
        """,
        part_of_cids,
        child_ids,
        part_of_effs,
        storyline_id,
        now,
    )

    rollup_people = [
        (pid, info)
        for idx_p, (pid, info) in enumerate(ranked_people)
        if info["count"] >= 2 or idx_p < 5 or len(members) <= 3
    ]
    touched_people: set[uuid.UUID] = set()
    if rollup_people:
        p_cids = [
            uuid.UUID(
                connection_uuid(str(pid), str(storyline_id), "ATTENDED", None, None)
            )
            for pid, _ in rollup_people
        ]
        p_src_ids = [pid for pid, _ in rollup_people]
        p_weights = [
            round(
                min(
                    25.0,
                    max(
                        0.4, info["weight_sum"] * 0.65 + math.log1p(info["count"]) * 1.5
                    ),
                ),
                4,
            )
            for _, info in rollup_people
        ]
        p_fresh = [
            round(max(0.25, min(1.0, info["max_fresh"])), 4)
            for _, info in rollup_people
        ]
        p_smart = [
            round(wt * (0.65 + 0.35 * fr) + math.log1p(len(members)) * 0.4, 4)
            for wt, fr in zip(p_weights, p_fresh, strict=True)
        ]
        p_descrs = [
            (
                f"Involved in {info['count']} developments"
                if info["count"] > 1
                else "Involved in storyline"
            )
            for _, info in rollup_people
        ]
        await conn.execute(
            """
            INSERT INTO connection
                (id, source_id, target_id, source_type, target_type, effective_at,
                 label, description, origin, freshness, weight, smart_rank_score, weight_updated_at)
            SELECT u.cid, u.pid, $7::uuid, 'person', 'event', $8::timestamp,
                   'ATTENDED', u.descr, 'storyline', u.fr, u.wt, u.sr, $9::timestamp
            FROM unnest(
                $1::uuid[], $2::uuid[], $3::float8[], $4::float8[], $5::float8[], $6::text[]
            ) AS u(cid, pid, wt, fr, sr, descr)
            ON CONFLICT (id) DO UPDATE SET
                weight = GREATEST(connection.weight, EXCLUDED.weight),
                freshness = GREATEST(connection.freshness, EXCLUDED.freshness),
                smart_rank_score = GREATEST(connection.smart_rank_score, EXCLUDED.smart_rank_score),
                effective_at = GREATEST(COALESCE(connection.effective_at, EXCLUDED.effective_at), EXCLUDED.effective_at),
                description = EXCLUDED.description,
                weight_updated_at = EXCLUDED.weight_updated_at
            """,
            p_cids,
            p_src_ids,
            p_weights,
            p_fresh,
            p_smart,
            p_descrs,
            storyline_id,
            latest,
            now,
        )
        touched_people.update(p_src_ids)

    return len(rollup_people), touched_people


async def _embed_missing_events_sql(
    conn: asyncpg.Connection,
    events: Sequence[dict[str, Any]],
    *,
    embedder: EmbeddingProvider,
    event_vector_version: str,
    now: datetime,
) -> dict[uuid.UUID, np.ndarray]:
    """Batch-embed leaf events missing vectors and persist them to `entity_vector`."""
    if not events:
        return {}
    texts = [
        format_embedding_text(
            title=str(ev.get("name") or ""),
            description=ev.get("description"),
            country_code=None,
        )
        for ev in events
    ]
    raw_vecs = embedder.embed_texts(texts)
    out: dict[uuid.UUID, np.ndarray] = {}
    v_ids: list[uuid.UUID] = []
    v_dims: list[int] = []
    v_jsons: list[str] = []
    v_fcnts: list[int] = []
    for ev, txt, vec in zip(events, texts, raw_vecs, strict=True):
        eid = ev["id"]
        arr = np.asarray(vec, dtype=np.float32)
        out[eid] = arr
        v_ids.append(eid)
        v_dims.append(len(vec))
        v_jsons.append(json.dumps(vec))
        v_fcnts.append(max(1, len(txt.split())))

    for off in range(0, len(v_ids), 500):
        sl = slice(off, off + 500)
        await conn.execute(
            """
            INSERT INTO entity_vector
                (entity_id, vector_dim, vector_json, norm, feature_count, vector_version, updated_at)
            SELECT u.id, u.dim, u.vjson, 1.0, u.fcnt, $5::text, $6::timestamp
            FROM unnest($1::uuid[], $2::int4[], $3::text[], $4::int4[]) AS u(id, dim, vjson, fcnt)
            ON CONFLICT (entity_id) DO UPDATE SET
                vector_dim = EXCLUDED.vector_dim,
                vector_json = EXCLUDED.vector_json,
                norm = 1.0,
                feature_count = EXCLUDED.feature_count,
                vector_version = EXCLUDED.vector_version,
                updated_at = EXCLUDED.updated_at
            """,
            v_ids[sl],
            v_dims[sl],
            v_jsons[sl],
            v_fcnts[sl],
            event_vector_version,
            now,
        )
    return out


async def group_parent_events_sql(
    conn: asyncpg.Connection,
    *,
    event_vector_version: str,
    lookback_hours: float = 168.0,
    min_parent_subevents: int = 3,
    max_active_events: int = 10000,
    max_events_to_embed: int = 5000,
    max_people_storylines: int = 600,
    person_ids: Sequence[uuid.UUID] | None = None,
    rebuild_storylines: bool = False,
    title_provider: StorylineTitleProvider | None = None,
    llm_config: StorylineLLMConfig | None = None,
    embedder: EmbeddingProvider | None = None,
) -> tuple[ParentEventGroupingStats, set[uuid.UUID], set[uuid.UUID]]:
    """Classify active event size/scope and materialize cross-lingual artificial Storylines."""
    has_parent_cols = bool(
        await conn.fetchval(
            "SELECT COUNT(*) = 5 FROM information_schema.columns "
            "WHERE table_name = 'entity' AND column_name IN "
            "('is_parent_event', 'parent_event_id', 'event_size', 'event_scope', 'subevent_count')"
        )
    )
    if not has_parent_cols:
        return ParentEventGroupingStats(), set(), set()

    effective_llm_cfg = llm_config or StorylineLLMConfig.from_env()
    owns_provider = title_provider is None
    provider = title_provider or build_storyline_llm_provider(effective_llm_cfg)
    llm_calls_used = 0
    try:
        return await _group_parent_events_sql_impl(
            conn,
            event_vector_version=event_vector_version,
            lookback_hours=lookback_hours,
            min_parent_subevents=min_parent_subevents,
            max_active_events=max_active_events,
            max_events_to_embed=max_events_to_embed,
            max_people_storylines=max_people_storylines,
            person_ids=person_ids,
            rebuild_storylines=rebuild_storylines,
            provider=provider,
            llm_config=effective_llm_cfg,
            llm_calls_used=llm_calls_used,
            embedder=embedder,
        )
    finally:
        if owns_provider:
            await provider.aclose()


async def _group_parent_events_sql_impl(
    conn: asyncpg.Connection,
    *,
    event_vector_version: str,
    lookback_hours: float,
    min_parent_subevents: int,
    max_active_events: int,
    max_events_to_embed: int,
    max_people_storylines: int,
    person_ids: Sequence[uuid.UUID] | None,
    rebuild_storylines: bool,
    provider: StorylineTitleProvider,
    llm_config: StorylineLLMConfig,
    llm_calls_used: int,
    embedder: EmbeddingProvider | None,
) -> tuple[ParentEventGroupingStats, set[uuid.UUID], set[uuid.UUID]]:

    if rebuild_storylines and person_ids is None:
        # Zero-downtime rebuild: unlink leaf events and clear old synthetic Storyline edges
        # without deleting `entity` rows up front (avoids O(K^2) GIN trigram inverted-index
        # write amplification on CockroachDB). Active Storylines are upserted in place below,
        # and only truly orphaned 0-subevent Storylines are pruned 1 row at a time at the end.
        old_story_ids = [
            r["id"]
            for r in await conn.fetch(
                "SELECT id FROM entity "
                "WHERE type = 'event' AND is_parent_event = true AND origin != 'manual'"
            )
        ]
        for off in range(0, len(old_story_ids), 500):
            batch_ids = old_story_ids[off : off + 500]
            await conn.execute(
                "UPDATE entity SET parent_event_id = NULL WHERE parent_event_id = ANY($1::uuid[])",
                batch_ids,
            )
            await conn.execute(
                "UPDATE entity SET subevent_count = 0 WHERE id = ANY($1::uuid[])",
                batch_ids,
            )
            await conn.execute(
                "DELETE FROM event_mention_projection WHERE event_id = ANY($1::uuid[])",
                batch_ids,
            )
            await conn.execute(
                "DELETE FROM entity_vector WHERE entity_id = ANY($1::uuid[])",
                batch_ids,
            )
            await conn.execute(
                "DELETE FROM connection WHERE target_id = ANY($1::uuid[])",
                batch_ids,
            )
            await conn.execute(
                "DELETE FROM connection WHERE source_id = ANY($1::uuid[])",
                batch_ids,
            )

    now = datetime.now(UTC).replace(tzinfo=None)
    cutoff = now - timedelta(hours=lookback_hours)
    target_language = resolve_storyline_language(llm_config.target_language)
    has_i18n_col = bool(
        await conn.fetchval(
            "SELECT COUNT(*) = 1 FROM information_schema.columns "
            "WHERE table_name = 'entity' AND column_name = 'i18n_json'"
        )
    )

    # ── STEP 0: Embed unembedded active leaf events across ALL languages/countries ──
    if embedder is not None and person_ids is None and max_events_to_embed > 0:
        missing_rows = await conn.fetch(
            """
            SELECT e.id, e.name, e.description, e.country_code
            FROM entity e
            LEFT JOIN entity_vector ev
              ON ev.entity_id = e.id AND ev.vector_version = $1
            WHERE e.type = 'event'
              AND e.is_parent_event = false
              AND ev.entity_id IS NULL
              AND COALESCE(e.occurred_at, e.published_at, e.ingested_at) >= $2
            ORDER BY e.relevance_score DESC, e.occurred_at DESC NULLS LAST
            LIMIT $3
            """,
            event_vector_version,
            cutoff,
            max_events_to_embed,
        )
        if missing_rows:
            await _embed_missing_events_sql(
                conn,
                [dict(r) for r in missing_rows],
                embedder=embedder,
                event_vector_version=event_vector_version,
                now=now,
            )

    # ── TIER A: Macro Cross-Lingual Semantic Storylines ────────────────────────
    # Track macro Storyline centroids + canonical geos + median time for Tier B absorption
    macro_storylines: dict[uuid.UUID, tuple[np.ndarray, set[str], datetime | None]] = {}
    leaf_rows = await conn.fetch(
        """
        SELECT
            e.id, e.name, e.description, e.country_code, e.country_name, e.city,
            e.occurred_at, e.ended_at, e.published_at, e.ingested_at,
            e.connection_count, e.relevance_score, e.parent_event_id,
            ev.vector_json
        FROM entity e
        JOIN entity_vector ev
          ON ev.entity_id = e.id AND ev.vector_version = $1
        WHERE e.type = 'event'
          AND e.is_parent_event = false
          AND COALESCE(e.occurred_at, e.published_at, e.ingested_at) >= $2
        ORDER BY e.relevance_score DESC, e.occurred_at DESC NULLS LAST
        LIMIT $3
        """,
        event_vector_version,
        cutoff,
        max_active_events,
    )

    events_data: list[dict[str, Any]] = []
    vec_list: list[list[float]] = []
    for r in leaf_rows:
        try:
            parsed = json.loads(r["vector_json"])
            if not isinstance(parsed, list) or not parsed:
                continue
            events_data.append(dict(r))
            vec_list.append([float(x) for x in parsed])
        except (TypeError, ValueError):
            continue

    touched_parents: set[uuid.UUID] = set()
    touched_people: set[uuid.UUID] = set()
    total_classified = 0
    total_subevents_linked = 0
    total_person_rollups = 0

    if events_data:
        ev_ids = [e["id"] for e in events_data]

        mention_counts: dict[uuid.UUID, int] = {}
        for off in range(0, len(ev_ids), 1000):
            for r in await conn.fetch(
                """
                SELECT target_id, count(*) AS cnt
                FROM connection
                WHERE target_id = ANY($1::uuid[]) AND source_type = 'publication'
                GROUP BY target_id
                """,
                ev_ids[off : off + 1000],
            ):
                mention_counts[r["target_id"]] = int(r["cnt"])

        event_people: dict[uuid.UUID, list[tuple[uuid.UUID, str, float, float]]] = (
            defaultdict(list)
        )
        for off in range(0, len(ev_ids), 1000):
            for r in await conn.fetch(
                """
                SELECT c.target_id AS event_id, c.source_id AS person_id,
                       p.name AS person_name, c.weight, c.freshness
                FROM connection c
                JOIN entity p ON p.id = c.source_id
                WHERE c.target_id = ANY($1::uuid[])
                  AND c.source_type = 'person'
                  AND c.label = 'ATTENDED'
                  AND p.is_journalist = false
                """,
                ev_ids[off : off + 1000],
            ):
                event_people[r["event_id"]].append(
                    (
                        r["person_id"],
                        str(r["person_name"]),
                        float(r["weight"] or 0.0),
                        float(r["freshness"] or 0.0),
                    )
                )

        # Classify size & scope for all active leaf events
        size_upd_ids: list[uuid.UUID] = []
        size_upd_vals: list[str] = []
        scope_upd_vals: list[str] = []
        for ev in events_data:
            eid = ev["id"]
            mcnt = mention_counts.get(eid, 0)
            sz = classify_event_size(subevent_count=0, mention_count=mcnt)
            sc = classify_event_scope(
                country_codes={ev["country_code"]} if ev.get("country_code") else set(),
                cities={ev["city"]} if ev.get("city") else set(),
            )
            size_upd_ids.append(eid)
            size_upd_vals.append(sz)
            scope_upd_vals.append(sc)

        for off in range(0, len(size_upd_ids), 500):
            sl = slice(off, off + 500)
            await conn.execute(
                """
                UPDATE entity AS e
                SET event_size = u.sz, event_scope = u.sc
                FROM unnest($1::uuid[], $2::text[], $3::text[]) AS u(id, sz, sc)
                WHERE e.id = u.id
                """,
                size_upd_ids[sl],
                size_upd_vals[sl],
                scope_upd_vals[sl],
            )
        total_classified = len(size_upd_ids)

        existing_parents = await conn.fetch(
            """
            SELECT e.id, e.name, ev.vector_json
            FROM entity e
            LEFT JOIN entity_vector ev
              ON ev.entity_id = e.id AND ev.vector_version = $1
            WHERE e.type = 'event'
              AND e.is_parent_event = true
              AND COALESCE(e.ended_at, e.occurred_at, e.ingested_at) >= $2
            """,
            event_vector_version,
            cutoff - timedelta(hours=24),
        )
        existing_parent_vecs: dict[uuid.UUID, np.ndarray] = {}
        for pr in existing_parents:
            if pr["vector_json"]:
                try:
                    arr = np.asarray(json.loads(pr["vector_json"]), dtype=np.float32)
                    if arr.size > 0:
                        existing_parent_vecs[pr["id"]] = arr
                except (TypeError, ValueError):
                    continue

        target_dim = len(vec_list[0])
        filtered_events: list[dict[str, Any]] = []
        filtered_vecs: list[list[float]] = []
        for ev, v in zip(events_data, vec_list, strict=True):
            if len(v) == target_dim:
                filtered_events.append(ev)
                filtered_vecs.append(v)

        vec_mat = np.asarray(filtered_vecs, dtype=np.float32)
        clusters = cluster_active_events_to_parents(
            filtered_events,
            vec_mat,
            min_subevents=min_parent_subevents,
        )

        claimed_existing_parents: set[uuid.UUID] = set()
        for member_idxs in clusters:
            members = [filtered_events[idx] for idx in member_idxs]
            cl_vecs = vec_mat[member_idxs]
            centroid = cl_vecs.mean(axis=0)
            c_norm = float(np.linalg.norm(centroid))
            if c_norm > 0.0:
                centroid = centroid / c_norm

            parent_votes = Counter(
                m["parent_event_id"]
                for m in members
                if m.get("parent_event_id") is not None
                and m["parent_event_id"] not in claimed_existing_parents
            )
            parent_id: uuid.UUID | None = None
            if parent_votes:
                top_pid, top_cnt = parent_votes.most_common(1)[0]
                if top_cnt >= 2:
                    parent_id = top_pid
            if parent_id is None and existing_parent_vecs:
                best_ep_sim = 0.74
                for ep_id, ep_vec in existing_parent_vecs.items():
                    if (
                        ep_id in claimed_existing_parents
                        or ep_vec.shape != centroid.shape
                    ):
                        continue
                    s_val = float(centroid @ ep_vec)
                    if s_val >= best_ep_sim:
                        best_ep_sim = s_val
                        parent_id = ep_id

            times = [
                m["occurred_at"] or m["published_at"] or m["ingested_at"]
                for m in members
                if (m["occurred_at"] or m["published_at"] or m["ingested_at"])
                is not None
            ]
            earliest = min(times) if times else now
            latest = max(max(times) if times else earliest, earliest)

            countries = {
                str(m["country_code"]).upper() for m in members if m.get("country_code")
            }
            cities = {str(m["city"]) for m in members if m.get("city")}
            total_mentions = sum(mention_counts.get(m["id"], 0) for m in members)
            p_size = classify_event_size(
                subevent_count=len(members), mention_count=total_mentions
            )
            p_scope = classify_event_scope(country_codes=countries, cities=cities)

            country_counts = Counter(
                (str(m["country_code"]).upper(), m.get("country_name"))
                for m in members
                if m.get("country_code")
            )
            modal_cc, modal_cn = (
                country_counts.most_common(1)[0][0] if country_counts else (None, None)
            )
            if modal_cc and not modal_cn:
                modal_cn = _COUNTRY_DISPLAY_NAME.get(modal_cc)

            person_stats: dict[uuid.UUID, dict[str, Any]] = {}
            for m in members:
                for pid, pname, pw, pf in event_people.get(m["id"], ()):
                    entry = person_stats.setdefault(
                        pid,
                        {
                            "name": pname,
                            "count": 0,
                            "weight_sum": 0.0,
                            "max_fresh": 0.0,
                        },
                    )
                    entry["count"] += 1
                    entry["weight_sum"] += pw
                    entry["max_fresh"] = max(entry["max_fresh"], pf)

            ranked_people = sorted(
                person_stats.items(),
                key=lambda kv: (kv[1]["count"], kv[1]["weight_sum"]),
                reverse=True,
            )
            top_person_names = [kv[1]["name"] for kv in ranked_people[:4]]
            title = synthesize_storyline_title(
                members,
                top_person_names=top_person_names,
                modal_country_code=modal_cc,
                earliest=earliest,
                target_language=target_language,
            )
            description = build_parent_description(
                size=p_size,
                scope=p_scope,
                subevent_count=len(members),
                country_count=len(countries),
                top_person_names=top_person_names,
                modal_country_name=modal_cn,
                earliest=earliest,
                target_language=target_language,
            )

            # Optional pluggable LLM synthesis for macro Storylines (strictly budgeted + safe fallback)
            if (
                provider.is_llm
                and len(members) >= llm_config.min_subevents_for_llm
                and llm_calls_used < llm_config.max_llm_calls_per_run
            ):
                llm_calls_used += 1
                country_display_names = tuple(
                    _COUNTRY_DISPLAY_NAME.get(cc, cc) for cc in sorted(countries)
                )
                llm_out = await provider.generate(
                    StorylineNamingInput(
                        member_headlines=tuple(
                            str(m.get("name") or "") for m in members[:12]
                        ),
                        top_people=tuple(top_person_names[:5]),
                        country_names=country_display_names,
                        event_size=p_size,
                        event_scope=p_scope,
                        subevent_count=len(members),
                        earliest=earliest,
                        latest=latest,
                        target_language=target_language,
                    )
                )
                if llm_out is not None:
                    title = llm_out.title
                    if llm_out.description:
                        description = llm_out.description

            i18n_payload = build_storyline_i18n_json(
                members,
                size=p_size,
                scope=p_scope,
                country_count=len(countries),
                top_person_names=top_person_names,
                modal_country_code=modal_cc,
                modal_country_name=modal_cn,
                earliest=earliest,
                primary_language=target_language,
                primary_title=title,
                primary_description=description,
            )

            if parent_id is None:
                parent_id = _deterministic_storyline_id(title, earliest)
            claimed_existing_parents.add(parent_id)

            max_sub_rel = max(float(m.get("relevance_score") or 0.0) for m in members)
            parent_rel = round(max_sub_rel * 1.15 + math.log1p(len(members)) * 4.5, 4)

            rollups, p_touched = await _upsert_storyline_cluster(
                conn,
                storyline_id=parent_id,
                title=title,
                description=description,
                modal_cc=modal_cc,
                modal_cn=modal_cn,
                earliest=earliest,
                latest=latest,
                now=now,
                members=members,
                total_mentions=total_mentions,
                p_size=p_size,
                p_scope=p_scope,
                parent_rel=parent_rel,
                ranked_people=ranked_people,
                centroid=centroid,
                event_vector_version=event_vector_version,
                i18n_json=i18n_payload,
                has_i18n_col=has_i18n_col,
            )
            total_subevents_linked += len(members)
            total_person_rollups += rollups
            touched_parents.add(parent_id)
            touched_people.update(p_touched)
            cl_geo_cnt: Counter[str] = Counter()
            for m in members:
                for g in _event_geo_set(m):
                    cl_geo_cnt[g] += 1
            cl_geos = {
                g
                for g, cnt in cl_geo_cnt.most_common(4)
                if cnt >= max(2, math.ceil(len(members) * 0.20))
            }
            if not cl_geos and cl_geo_cnt:
                cl_geos = {cl_geo_cnt.most_common(1)[0][0]}
            macro_storylines[parent_id] = (centroid, cl_geos, latest)

    # Also load active macro Storyline centroids from DB when running incremental (person_ids) mode
    if not macro_storylines:
        existing_macro_rows = await conn.fetch(
            """
            SELECT e.id, e.name, e.description, e.ended_at, e.occurred_at, ev.vector_json
            FROM entity e
            JOIN entity_vector ev
              ON ev.entity_id = e.id AND ev.vector_version = $1
            WHERE e.type = 'event'
              AND e.is_parent_event = true
              AND e.subevent_count >= 3
              AND COALESCE(e.ended_at, e.occurred_at, e.ingested_at) >= $2
            ORDER BY e.subevent_count DESC
            LIMIT 400
            """,
            event_vector_version,
            cutoff - timedelta(hours=24),
        )
        for mr in existing_macro_rows:
            try:
                arr = np.asarray(json.loads(mr["vector_json"]), dtype=np.float32)
                if arr.size > 0:
                    macro_storylines[mr["id"]] = (
                        arr,
                        _event_geo_set(dict(mr)),
                        mr["ended_at"] or mr["occurred_at"],
                    )
            except (TypeError, ValueError):
                continue

    # ── TIER B: Cross-Lingual Absorption into Macro Storylines + Multilingual Per-Person Storylines ──
    if person_ids is not None:
        target_person_rows = await conn.fetch(
            """
            SELECT id, name
            FROM entity
            WHERE id = ANY($1::uuid[]) AND type = 'person' AND is_journalist = false
            """,
            list(person_ids),
        )
    elif max_people_storylines > 0:
        target_person_rows = await conn.fetch(
            """
            SELECT id, name
            FROM entity
            WHERE type = 'person' AND is_journalist = false AND connection_count > 0
            ORDER BY relevance_score DESC, connection_count DESC
            LIMIT $1
            """,
            max_people_storylines,
        )
    else:
        target_person_rows = []

    if target_person_rows:
        target_pids = [r["id"] for r in target_person_rows]
        pname_by_id = {r["id"]: str(r["name"]) for r in target_person_rows}

        # Batch fetch top ungrouped leaf events per person (up to 30 per person)
        per_person_events: dict[uuid.UUID, list[dict[str, Any]]] = defaultdict(list)
        for off in range(0, len(target_pids), 100):
            batch_pids = target_pids[off : off + 100]
            rows = await conn.fetch(
                """
                WITH ranked AS (
                    SELECT
                        c.source_id AS person_id,
                        c.weight AS edge_weight,
                        c.freshness AS edge_freshness,
                        e.id, e.name, e.description, e.country_code, e.country_name, e.city,
                        e.occurred_at, e.ended_at, e.published_at, e.ingested_at,
                        e.connection_count, e.relevance_score,
                        row_number() OVER (
                            PARTITION BY c.source_id
                            ORDER BY c.weight DESC, c.freshness DESC, e.relevance_score DESC
                        ) AS rn
                    FROM connection c
                    JOIN entity e ON e.id = c.target_id
                    WHERE c.source_id = ANY($1::uuid[])
                      AND c.label = 'ATTENDED'
                      AND e.type = 'event'
                      AND e.is_parent_event = false
                      AND e.parent_event_id IS NULL
                )
                SELECT * FROM ranked WHERE rn <= 30
                """,
                batch_pids,
            )
            for r in rows:
                per_person_events[r["person_id"]].append(dict(r))

        # Load or compute 384-dim multilingual vectors for all Tier B leaf events
        tier_b_unique_events: dict[uuid.UUID, dict[str, Any]] = {}
        for ev_list in per_person_events.values():
            for ev in ev_list:
                tier_b_unique_events.setdefault(ev["id"], ev)

        tier_b_vecs: dict[uuid.UUID, np.ndarray] = {}
        all_tb_ids = list(tier_b_unique_events.keys())
        for off in range(0, len(all_tb_ids), 1000):
            for vr in await conn.fetch(
                """
                SELECT entity_id, vector_json
                FROM entity_vector
                WHERE entity_id = ANY($1::uuid[]) AND vector_version = $2
                """,
                all_tb_ids[off : off + 1000],
                event_vector_version,
            ):
                try:
                    arr = np.asarray(json.loads(vr["vector_json"]), dtype=np.float32)
                    if arr.size > 0:
                        tier_b_vecs[vr["entity_id"]] = arr
                except (TypeError, ValueError):
                    continue

        if embedder is not None:
            unembedded_tb = [
                ev for eid, ev in tier_b_unique_events.items() if eid not in tier_b_vecs
            ]
            if unembedded_tb:
                newly_embedded = await _embed_missing_events_sql(
                    conn,
                    unembedded_tb[:4000],
                    embedder=embedder,
                    event_vector_version=event_vector_version,
                    now=now,
                )
                tier_b_vecs.update(newly_embedded)

        # Prepare vectorized macro Storyline matrix for Pass 4 cross-lingual absorption
        macro_ids: list[uuid.UUID] = []
        macro_geo_list: list[set[str]] = []
        macro_time_list: list[datetime | None] = []
        macro_vec_list: list[np.ndarray] = []
        if macro_storylines:
            first_dim = next(iter(macro_storylines.values()))[0].shape[0]
            for m_sid, (m_vec, m_geos, m_ts) in macro_storylines.items():
                if m_vec.shape[0] == first_dim:
                    macro_ids.append(m_sid)
                    macro_geo_list.append(m_geos)
                    macro_time_list.append(m_ts)
                    macro_vec_list.append(m_vec)
        macro_mat: np.ndarray | None = (
            np.asarray(macro_vec_list, dtype=np.float32) if macro_vec_list else None
        )

        # Track leaf events claimed across Tier B and batch-write all Storylines in 500-row chunks
        claimed_leaf_ids: set[uuid.UUID] = set()
        absorbed_leaf_to_macro: dict[uuid.UUID, uuid.UUID] = {}
        b_ent_ids: list[uuid.UUID] = []
        b_ent_names: list[str] = []
        b_ent_descs: list[str] = []
        b_ent_ccs: list[str | None] = []
        b_ent_cns: list[str | None] = []
        b_ent_starts: list[datetime] = []
        b_ent_ends: list[datetime] = []
        b_ent_conncnts: list[int] = []
        b_ent_rels: list[float] = []
        b_ent_sizes: list[str] = []
        b_ent_scopes: list[str] = []
        b_ent_subcnts: list[int] = []
        b_ent_i18ns: list[str] = []
        b_seen_story_ids: set[uuid.UUID] = set()

        b_child_ids: list[uuid.UUID] = []
        b_child_pids: list[uuid.UUID] = []
        b_part_cids: list[uuid.UUID] = []
        b_part_effs: list[datetime] = []

        b_att_cids: list[uuid.UUID] = []
        b_att_pids: list[uuid.UUID] = []
        b_att_sids: list[uuid.UUID] = []
        b_att_wts: list[float] = []
        b_att_frs: list[float] = []
        b_att_srs: list[float] = []
        b_att_effs: list[datetime] = []
        b_att_descrs: list[str] = []

        # Pass 4: Absorb non-English & remaining ungrouped leaf events directly into
        # matching multilingual macro Storylines BEFORE forming per-person Storylines!
        if macro_mat is not None:
            for pid in target_pids:
                for ev in per_person_events.get(pid, ()):
                    eid = ev["id"]
                    if is_non_event_noise(str(ev.get("name") or "")):
                        continue
                    matched_macro = absorbed_leaf_to_macro.get(eid)
                    if matched_macro is None and eid not in claimed_leaf_ids:
                        ev_vec = tier_b_vecs.get(eid)
                        if ev_vec is not None and ev_vec.shape[0] == macro_mat.shape[1]:
                            sims = macro_mat @ ev_vec
                            best_idx = int(np.argmax(sims))
                            best_sim = float(sims[best_idx])
                            ev_geos = _event_geo_set(ev)
                            shared_g = bool(ev_geos & macro_geo_list[best_idx])
                            req = 0.52 if shared_g else 0.66
                            if best_sim >= req:
                                ev_ts = (
                                    ev.get("occurred_at")
                                    or ev.get("published_at")
                                    or ev.get("ingested_at")
                                )
                                m_ts = macro_time_list[best_idx]
                                if (
                                    ev_ts is None
                                    or m_ts is None
                                    or abs((ev_ts - m_ts).total_seconds()) / 3600.0
                                    <= 144.0
                                ):
                                    matched_macro = macro_ids[best_idx]
                                    absorbed_leaf_to_macro[eid] = matched_macro
                                    claimed_leaf_ids.add(eid)
                                    b_child_ids.append(eid)
                                    b_child_pids.append(matched_macro)
                                    b_part_cids.append(
                                        uuid.UUID(
                                            connection_uuid(
                                                str(eid),
                                                str(matched_macro),
                                                "PART_OF",
                                                None,
                                                None,
                                            )
                                        )
                                    )
                                    b_part_effs.append(ev_ts or now)
                    if matched_macro is not None:
                        ev_ts = (
                            ev.get("occurred_at")
                            or ev.get("published_at")
                            or ev.get("ingested_at")
                            or now
                        )
                        ew = float(ev.get("edge_weight") or 0.8)
                        ef = float(ev.get("edge_freshness") or 0.5)
                        wt = round(min(25.0, max(0.8, ew * 1.1 + 1.2)), 4)
                        fr = round(max(0.25, min(1.0, ef)), 4)
                        sr = round(wt * (0.65 + 0.35 * fr) + 1.2, 4)
                        b_att_cids.append(
                            uuid.UUID(
                                connection_uuid(
                                    str(pid),
                                    str(matched_macro),
                                    "ATTENDED",
                                    None,
                                    None,
                                )
                            )
                        )
                        b_att_pids.append(pid)
                        b_att_sids.append(matched_macro)
                        b_att_wts.append(wt)
                        b_att_frs.append(fr)
                        b_att_srs.append(sr)
                        b_att_effs.append(ev_ts)
                        b_att_descrs.append("Involved in storyline")
                        touched_parents.add(matched_macro)
                        touched_people.add(pid)

        for pid in target_pids:
            raw_evs = [
                e
                for e in per_person_events.get(pid, ())
                if e["id"] not in claimed_leaf_ids
            ]
            if not raw_evs:
                continue
            groups = cluster_person_leaf_events_multilingual(raw_evs, tier_b_vecs)
            groups.sort(
                key=lambda g: (
                    len(g) >= 2,
                    sum(float(raw_evs[i]["edge_weight"] or 0.0) for i in g),
                    len(g),
                ),
                reverse=True,
            )
            pname = pname_by_id[pid]
            created_for_person = 0
            for grp in groups:
                if created_for_person >= 10:
                    break
                members = [
                    raw_evs[i] for i in grp if raw_evs[i]["id"] not in claimed_leaf_ids
                ]
                if not members:
                    continue
                for m in members:
                    claimed_leaf_ids.add(m["id"])

                times = [
                    m["occurred_at"] or m["published_at"] or m["ingested_at"]
                    for m in members
                    if (m["occurred_at"] or m["published_at"] or m["ingested_at"])
                    is not None
                ]
                earliest = min(times) if times else now
                latest = max(max(times) if times else earliest, earliest)

                countries = {
                    str(m["country_code"]).upper()
                    for m in members
                    if m.get("country_code")
                }
                cities = {str(m["city"]) for m in members if m.get("city")}
                country_counts = Counter(
                    (str(m["country_code"]).upper(), m.get("country_name"))
                    for m in members
                    if m.get("country_code")
                )
                modal_cc, modal_cn = (
                    country_counts.most_common(1)[0][0]
                    if country_counts
                    else (None, None)
                )
                if modal_cc and not modal_cn:
                    modal_cn = _COUNTRY_DISPLAY_NAME.get(modal_cc)

                max_cc = sum(int(m.get("connection_count") or 0) for m in members)
                p_size = classify_event_size(
                    subevent_count=len(members), mention_count=max_cc
                )
                p_scope = classify_event_scope(country_codes=countries, cities=cities)
                title = synthesize_storyline_title(
                    members,
                    top_person_names=[pname],
                    modal_country_code=modal_cc,
                    earliest=earliest,
                    target_language=target_language,
                )
                single_desc = (
                    str(members[0].get("description") or "")
                    if len(members) == 1
                    else None
                )
                description = build_parent_description(
                    size=p_size,
                    scope=p_scope,
                    subevent_count=len(members),
                    country_count=len(countries),
                    top_person_names=[pname],
                    modal_country_name=modal_cn,
                    single_event_description=single_desc,
                    earliest=earliest,
                    target_language=target_language,
                )
                b_i18n = build_storyline_i18n_json(
                    members,
                    size=p_size,
                    scope=p_scope,
                    country_count=len(countries),
                    top_person_names=[pname],
                    modal_country_code=modal_cc,
                    modal_country_name=modal_cn,
                    single_event_description=single_desc,
                    earliest=earliest,
                    primary_language=target_language,
                    primary_title=title,
                    primary_description=description,
                )
                storyline_id = _deterministic_storyline_id(
                    title, earliest, salt=f"p:{str(pid)[:8]}"
                )
                weight_sum = sum(float(m.get("edge_weight") or 0.5) for m in members)
                max_fresh = max(float(m.get("edge_freshness") or 0.25) for m in members)
                max_sub_rel = max(
                    float(m.get("relevance_score") or 0.0) for m in members
                )
                parent_rel = round(
                    max_sub_rel * 1.1 + math.log1p(len(members)) * 3.0, 4
                )

                if (
                    storyline_id not in b_seen_story_ids
                    and storyline_id not in touched_parents
                ):
                    b_seen_story_ids.add(storyline_id)
                    b_ent_ids.append(storyline_id)
                    b_ent_names.append(title)
                    b_ent_descs.append(description)
                    b_ent_ccs.append(modal_cc)
                    b_ent_cns.append(modal_cn)
                    b_ent_starts.append(earliest)
                    b_ent_ends.append(latest)
                    b_ent_conncnts.append(len(members) + max_cc)
                    b_ent_rels.append(parent_rel)
                    b_ent_sizes.append(p_size)
                    b_ent_scopes.append(p_scope)
                    b_ent_subcnts.append(len(members))
                    b_ent_i18ns.append(b_i18n)

                for m in members:
                    cid_leaf = m["id"]
                    b_child_ids.append(cid_leaf)
                    b_child_pids.append(storyline_id)
                    b_part_cids.append(
                        uuid.UUID(
                            connection_uuid(
                                str(cid_leaf), str(storyline_id), "PART_OF", None, None
                            )
                        )
                    )
                    b_part_effs.append(
                        m["occurred_at"] or m["published_at"] or earliest
                    )

                wt = round(
                    min(
                        25.0,
                        max(0.4, weight_sum * 0.65 + math.log1p(len(members)) * 1.5),
                    ),
                    4,
                )
                fr = round(max(0.25, min(1.0, max_fresh)), 4)
                sr = round(wt * (0.65 + 0.35 * fr) + math.log1p(len(members)) * 0.4, 4)
                b_att_cids.append(
                    uuid.UUID(
                        connection_uuid(
                            str(pid), str(storyline_id), "ATTENDED", None, None
                        )
                    )
                )
                b_att_pids.append(pid)
                b_att_sids.append(storyline_id)
                b_att_wts.append(wt)
                b_att_frs.append(fr)
                b_att_srs.append(sr)
                b_att_effs.append(latest)
                b_att_descrs.append(
                    f"Involved in {len(members)} developments"
                    if len(members) > 1
                    else "Involved in storyline"
                )
                touched_parents.add(storyline_id)
                touched_people.add(pid)
                created_for_person += 1

        # Deduplicate Tier B ATTENDED rollups by connection ID so CockroachDB ON CONFLICT
        # never receives duplicate keys within the same unnest chunk!
        dedup_att: dict[
            uuid.UUID,
            tuple[uuid.UUID, uuid.UUID, float, float, float, datetime, str],
        ] = {}
        for cid, apid, asid, awt, afr, asr, aeff, adesc in zip(
            b_att_cids,
            b_att_pids,
            b_att_sids,
            b_att_wts,
            b_att_frs,
            b_att_srs,
            b_att_effs,
            b_att_descrs,
            strict=True,
        ):
            prev = dedup_att.get(cid)
            if prev is None:
                dedup_att[cid] = (apid, asid, awt, afr, asr, aeff, adesc)
            else:
                dedup_att[cid] = (
                    apid,
                    asid,
                    max(prev[2], awt),
                    max(prev[3], afr),
                    max(prev[4], asr),
                    max(prev[5], aeff),
                    adesc if len(adesc) >= len(prev[6]) else prev[6],
                )

        b_att_cids = list(dedup_att.keys())
        b_att_pids = [v[0] for v in dedup_att.values()]
        b_att_sids = [v[1] for v in dedup_att.values()]
        b_att_wts = [v[2] for v in dedup_att.values()]
        b_att_frs = [v[3] for v in dedup_att.values()]
        b_att_srs = [v[4] for v in dedup_att.values()]
        b_att_effs = [v[5] for v in dedup_att.values()]
        b_att_descrs = [v[6] for v in dedup_att.values()]

        # Execute batched unnest upserts (500 rows/chunk -> finishes 5,000+ storylines in ~4 seconds!)
        for off in range(0, len(b_ent_ids), 500):
            sl = slice(off, off + 500)
            if has_i18n_col:
                await conn.execute(
                    """
                    INSERT INTO entity (
                        id, type, name, description, country_code, country_name,
                        occurred_at, ended_at, ingested_at, origin,
                        connection_count, relevance_score,
                        is_parent_event, parent_event_id, event_size, event_scope, subevent_count, i18n_json
                    )
                    SELECT
                        u.id, 'event', u.name, u.descr, u.cc, u.cn,
                        u.st, u.en, $14::timestamp, 'storyline',
                        u.ccnt, u.rel,
                        true, NULL, u.sz, u.sc, u.subc, u.i18n
                    FROM unnest(
                        $1::uuid[], $2::text[], $3::text[], $4::text[], $5::text[],
                        $6::timestamp[], $7::timestamp[], $8::int4[], $9::float8[],
                        $10::text[], $11::text[], $12::int4[], $13::text[]
                    ) AS u(id, name, descr, cc, cn, st, en, ccnt, rel, sz, sc, subc, i18n)
                    ON CONFLICT (id) DO UPDATE SET
                        name = CASE
                            WHEN entity.origin = 'manual' OR EXCLUDED.subevent_count < entity.subevent_count
                            THEN entity.name ELSE EXCLUDED.name
                        END,
                        description = CASE
                            WHEN entity.origin = 'manual' OR EXCLUDED.subevent_count < entity.subevent_count
                            THEN entity.description ELSE EXCLUDED.description
                        END,
                        i18n_json = CASE
                            WHEN entity.origin = 'manual' OR EXCLUDED.subevent_count < entity.subevent_count
                            THEN entity.i18n_json ELSE COALESCE(EXCLUDED.i18n_json, entity.i18n_json)
                        END,
                        occurred_at = LEAST(COALESCE(entity.occurred_at, EXCLUDED.occurred_at), EXCLUDED.occurred_at),
                        ended_at = GREATEST(COALESCE(entity.ended_at, EXCLUDED.ended_at), EXCLUDED.ended_at),
                        connection_count = GREATEST(entity.connection_count, EXCLUDED.connection_count),
                        relevance_score = GREATEST(entity.relevance_score, EXCLUDED.relevance_score),
                        is_parent_event = true,
                        event_size = CASE
                            WHEN EXCLUDED.subevent_count < entity.subevent_count THEN entity.event_size
                            ELSE EXCLUDED.event_size
                        END,
                        event_scope = CASE
                            WHEN EXCLUDED.subevent_count < entity.subevent_count THEN entity.event_scope
                            ELSE EXCLUDED.event_scope
                        END,
                        subevent_count = GREATEST(entity.subevent_count, EXCLUDED.subevent_count)
                    """,
                    b_ent_ids[sl],
                    b_ent_names[sl],
                    b_ent_descs[sl],
                    b_ent_ccs[sl],
                    b_ent_cns[sl],
                    b_ent_starts[sl],
                    b_ent_ends[sl],
                    b_ent_conncnts[sl],
                    b_ent_rels[sl],
                    b_ent_sizes[sl],
                    b_ent_scopes[sl],
                    b_ent_subcnts[sl],
                    b_ent_i18ns[sl],
                    now,
                )
            else:
                await conn.execute(
                    """
                    INSERT INTO entity (
                        id, type, name, description, country_code, country_name,
                        occurred_at, ended_at, ingested_at, origin,
                        connection_count, relevance_score,
                        is_parent_event, parent_event_id, event_size, event_scope, subevent_count
                    )
                    SELECT
                        u.id, 'event', u.name, u.descr, u.cc, u.cn,
                        u.st, u.en, $13::timestamp, 'storyline',
                        u.ccnt, u.rel,
                        true, NULL, u.sz, u.sc, u.subc
                    FROM unnest(
                        $1::uuid[], $2::text[], $3::text[], $4::text[], $5::text[],
                        $6::timestamp[], $7::timestamp[], $8::int4[], $9::float8[],
                        $10::text[], $11::text[], $12::int4[]
                    ) AS u(id, name, descr, cc, cn, st, en, ccnt, rel, sz, sc, subc)
                    ON CONFLICT (id) DO UPDATE SET
                        name = CASE
                            WHEN entity.origin = 'manual' OR EXCLUDED.subevent_count < entity.subevent_count
                            THEN entity.name ELSE EXCLUDED.name
                        END,
                        description = CASE
                            WHEN entity.origin = 'manual' OR EXCLUDED.subevent_count < entity.subevent_count
                            THEN entity.description ELSE EXCLUDED.description
                        END,
                        occurred_at = LEAST(COALESCE(entity.occurred_at, EXCLUDED.occurred_at), EXCLUDED.occurred_at),
                        ended_at = GREATEST(COALESCE(entity.ended_at, EXCLUDED.ended_at), EXCLUDED.ended_at),
                        connection_count = GREATEST(entity.connection_count, EXCLUDED.connection_count),
                        relevance_score = GREATEST(entity.relevance_score, EXCLUDED.relevance_score),
                        is_parent_event = true,
                        event_size = CASE
                            WHEN EXCLUDED.subevent_count < entity.subevent_count THEN entity.event_size
                            ELSE EXCLUDED.event_size
                        END,
                        event_scope = CASE
                            WHEN EXCLUDED.subevent_count < entity.subevent_count THEN entity.event_scope
                            ELSE EXCLUDED.event_scope
                        END,
                        subevent_count = GREATEST(entity.subevent_count, EXCLUDED.subevent_count)
                    """,
                    b_ent_ids[sl],
                    b_ent_names[sl],
                    b_ent_descs[sl],
                    b_ent_ccs[sl],
                    b_ent_cns[sl],
                    b_ent_starts[sl],
                    b_ent_ends[sl],
                    b_ent_conncnts[sl],
                    b_ent_rels[sl],
                    b_ent_sizes[sl],
                    b_ent_scopes[sl],
                    b_ent_subcnts[sl],
                    now,
                )

        for off in range(0, len(b_child_ids), 500):
            sl = slice(off, off + 500)
            await conn.execute(
                """
                UPDATE entity AS e
                SET parent_event_id = u.pid
                FROM unnest($1::uuid[], $2::uuid[]) AS u(cid, pid)
                WHERE e.id = u.cid
                """,
                b_child_ids[sl],
                b_child_pids[sl],
            )
            await conn.execute(
                """
                INSERT INTO connection
                    (id, source_id, target_id, source_type, target_type, effective_at,
                     label, description, origin, freshness, weight, smart_rank_score, weight_updated_at)
                SELECT u.conn_id, u.src, u.dst, 'event', 'event', u.eff,
                       'PART_OF', 'Grouped into storyline', 'storyline', 1.0, 1.0, 0.0, $5::timestamp
                FROM unnest($1::uuid[], $2::uuid[], $3::uuid[], $4::timestamp[]) AS u(conn_id, src, dst, eff)
                ON CONFLICT (id) DO NOTHING
                """,
                b_part_cids[sl],
                b_child_ids[sl],
                b_child_pids[sl],
                b_part_effs[sl],
                now,
            )
        total_subevents_linked += len(b_child_ids)

        for off in range(0, len(b_att_cids), 500):
            sl = slice(off, off + 500)
            await conn.execute(
                """
                INSERT INTO connection
                    (id, source_id, target_id, source_type, target_type, effective_at,
                     label, description, origin, freshness, weight, smart_rank_score, weight_updated_at)
                SELECT u.cid, u.pid, u.sid, 'person', 'event', u.eff,
                       'ATTENDED', u.descr, 'storyline', u.fr, u.wt, u.sr, $9::timestamp
                FROM unnest(
                    $1::uuid[], $2::uuid[], $3::uuid[], $4::float8[], $5::float8[],
                    $6::float8[], $7::timestamp[], $8::text[]
                ) AS u(cid, pid, sid, wt, fr, sr, eff, descr)
                ON CONFLICT (id) DO UPDATE SET
                    weight = GREATEST(connection.weight, EXCLUDED.weight),
                    freshness = GREATEST(connection.freshness, EXCLUDED.freshness),
                    smart_rank_score = GREATEST(connection.smart_rank_score, EXCLUDED.smart_rank_score),
                    effective_at = GREATEST(COALESCE(connection.effective_at, EXCLUDED.effective_at), EXCLUDED.effective_at),
                    description = EXCLUDED.description,
                    weight_updated_at = EXCLUDED.weight_updated_at
                """,
                b_att_cids[sl],
                b_att_pids[sl],
                b_att_sids[sl],
                b_att_wts[sl],
                b_att_frs[sl],
                b_att_srs[sl],
                b_att_effs[sl],
                b_att_descrs[sl],
                now,
            )
        total_person_rollups += len(b_att_cids)

    # Reconcile exact subevent_count against linked children & prune orphaned synthetic Storylines
    prune_res = await prune_empty_storylines_on_conn(
        conn, reconcile_counts=(person_ids is None)
    )
    touched_people.update(prune_res["affected_person_ids"])

    stats = ParentEventGroupingStats(
        events_classified=total_classified,
        parent_events_upserted=len(touched_parents),
        subevents_linked=total_subevents_linked,
        person_rollups_written=total_person_rollups,
    )
    return stats, touched_parents, touched_people


async def _delete_single_entity_resilient(
    conn: asyncpg.Connection,
    entity_id: uuid.UUID,
) -> int:
    """Delete one `entity` row with CockroachDB retry (single-row avoids GIN O(K^2) lock contention)."""
    for attempt in range(5):
        try:
            await conn.execute("DELETE FROM entity WHERE id = $1", entity_id)
            return 1
        except asyncpg.PostgresError as exc:
            if attempt >= 4:
                _REGEN_LOGGER.error(
                    "Failed to delete empty Storyline %s after 5 attempts: %s",
                    entity_id,
                    exc,
                    exc_info=True,
                )
                raise
            _REGEN_LOGGER.warning(
                "Retrying delete of Storyline %s (attempt %d/5): %s",
                entity_id,
                attempt + 1,
                str(exc)[:180],
            )
            await asyncio.sleep(0.1 * (attempt + 1))
    return 0


async def _delete_entity_ids_resilient(
    conn: asyncpg.Connection,
    entity_ids: Sequence[uuid.UUID],
    *,
    pool: asyncpg.Pool | None = None,
    concurrency: int = 4,
) -> int:
    """Delete entity rows strictly 1-by-1 so CockroachDB's GIN trigram index never stalls."""
    if not entity_ids:
        return 0
    if pool is None or len(entity_ids) <= 4 or concurrency <= 1:
        deleted = 0
        for eid in entity_ids:
            deleted += await _delete_single_entity_resilient(conn, eid)
        return deleted

    sem = asyncio.Semaphore(max(1, min(6, concurrency)))

    async def _worker(eid: uuid.UUID) -> int:
        async with sem, pool.acquire() as pconn:
            return await _delete_single_entity_resilient(pconn, eid)

    results = await asyncio.gather(*(_worker(eid) for eid in entity_ids))
    return sum(results)


async def prune_empty_storylines_on_conn(
    conn: asyncpg.Connection,
    *,
    reconcile_counts: bool = True,
    pool: asyncpg.Pool | None = None,
    concurrency: int = 4,
) -> dict[str, Any]:
    """Delete all orphaned empty synthetic Storylines (`is_parent_event = true AND subevent_count = 0`).

    Cleans dependent projection, vector, source, alias, and connection rows in fast 200-row
    batches and deletes `entity` rows 1-by-1 (optionally across a bounded asyncpg pool) so
    CockroachDB's GIN trigram index never hits O(K^2) multi-row lock contention.
    """
    t_prune = time.perf_counter()
    _REGEN_LOGGER.info(
        "Starting empty Storyline pruning (reconcile_counts=%s, concurrency=%d)",
        reconcile_counts,
        concurrency,
    )
    if reconcile_counts:
        await conn.execute(
            """
            UPDATE entity AS p
            SET subevent_count = COALESCE(c.cnt, 0)
            FROM (
                SELECT p2.id, count(ch.id) AS cnt
                FROM entity p2
                LEFT JOIN entity ch ON ch.parent_event_id = p2.id
                WHERE p2.type = 'event' AND p2.is_parent_event = true
                GROUP BY p2.id
            ) AS c
            WHERE p.id = c.id
              AND p.subevent_count IS DISTINCT FROM COALESCE(c.cnt, 0)
            """
        )

    orphan_ids: list[uuid.UUID] = [
        r["id"]
        for r in await conn.fetch(
            """
            SELECT e.id
            FROM entity e
            WHERE e.type = 'event'
              AND e.is_parent_event = true
              AND e.origin != 'manual'
              AND e.subevent_count = 0
              AND NOT EXISTS (
                  SELECT 1 FROM entity ch WHERE ch.parent_event_id = e.id
              )
            """
        )
    ]
    _REGEN_LOGGER.info(
        "Found %d orphaned empty Storylines to prune (reconcile took %.1fs)",
        len(orphan_ids),
        time.perf_counter() - t_prune,
    )
    if not orphan_ids:
        return {
            "empty_storylines_pruned": 0,
            "affected_person_ids": set(),
            "affected_people": 0,
        }

    affected_person_ids: set[uuid.UUID] = set()
    deleted = 0
    for off in range(0, len(orphan_ids), 100):
        batch_ids = orphan_ids[off : off + 100]
        for prow in await conn.fetch(
            """
            SELECT DISTINCT source_id
            FROM connection
            WHERE target_id = ANY($1::uuid[])
              AND source_type = 'person'
            """,
            batch_ids,
        ):
            affected_person_ids.add(prow["source_id"])

        await conn.execute(
            "DELETE FROM event_mention_projection WHERE event_id = ANY($1::uuid[])",
            batch_ids,
        )
        await conn.execute(
            "DELETE FROM entity_vector WHERE entity_id = ANY($1::uuid[])",
            batch_ids,
        )
        await conn.execute(
            "DELETE FROM source_reference WHERE target_id = ANY($1::uuid[])",
            batch_ids,
        )
        await conn.execute(
            "DELETE FROM entity_alias WHERE alias_id = ANY($1::uuid[])",
            batch_ids,
        )
        await conn.execute(
            "DELETE FROM entity_alias WHERE canonical_id = ANY($1::uuid[])",
            batch_ids,
        )
        await conn.execute(
            "DELETE FROM connection WHERE target_id = ANY($1::uuid[])",
            batch_ids,
        )
        await conn.execute(
            "DELETE FROM connection WHERE source_id = ANY($1::uuid[])",
            batch_ids,
        )
        deleted += await _delete_entity_ids_resilient(
            conn,
            batch_ids,
            pool=pool,
            concurrency=concurrency,
        )
        elapsed_s = max(0.1, time.perf_counter() - t_prune)
        _REGEN_LOGGER.info(
            "Pruned %d/%d empty Storylines (%.1f rows/s, %d affected people)",
            deleted,
            len(orphan_ids),
            deleted / elapsed_s,
            len(affected_person_ids),
        )

    return {
        "empty_storylines_pruned": deleted,
        "affected_person_ids": affected_person_ids,
        "affected_people": len(affected_person_ids),
    }


async def prune_empty_storylines_sql(
    database_url: str,
    *,
    reconcile_counts: bool = True,
    concurrency: int = 4,
) -> dict[str, Any]:
    """Connect to CockroachDB/PostgreSQL and prune all orphaned empty synthetic Storylines."""
    dsn = (
        database_url.replace("cockroachdb+asyncpg://", "postgresql://")
        .replace("postgresql+asyncpg://", "postgresql://")
        .replace("cockroachdb://", "postgresql://")
    )
    pool_size = max(1, min(6, concurrency))
    pool = await asyncpg.create_pool(dsn, min_size=1, max_size=pool_size)
    try:
        async with pool.acquire() as conn:
            return await prune_empty_storylines_on_conn(
                conn,
                reconcile_counts=reconcile_counts,
                pool=pool,
                concurrency=pool_size,
            )
    finally:
        await pool.close()


async def normalize_existing_storyline_titles_sql(
    database_url: str,
    *,
    target_language: str = DEFAULT_STORYLINE_LANGUAGE,
) -> dict[str, int]:
    """Unify all active synthetic Storyline titles & descriptions in place into `target_language` + `i18n_json`.

    Runs strictly as in-place `UPDATE`s (zero entity deletions), updating titles/descriptions
    and writing localized `i18n_json` (`{"en": ..., "pl": ...}`) for every active Storyline.
    """
    lang = resolve_storyline_language(target_language)
    dsn = (
        database_url.replace("cockroachdb+asyncpg://", "postgresql://")
        .replace("postgresql+asyncpg://", "postgresql://")
        .replace("cockroachdb://", "postgresql://")
    )
    conn = await asyncpg.connect(dsn)
    try:
        prune_res = await prune_empty_storylines_on_conn(conn, reconcile_counts=True)
        has_i18n = bool(
            await conn.fetchval(
                "SELECT COUNT(*) = 1 FROM information_schema.columns "
                "WHERE table_name = 'entity' AND column_name = 'i18n_json'"
            )
        )
        storylines = await conn.fetch(
            """
            SELECT id, name, description, country_code, country_name,
                   occurred_at, event_size, event_scope, subevent_count
            FROM entity
            WHERE type = 'event'
              AND is_parent_event = true
              AND origin != 'manual'
              AND subevent_count > 0
            """
        )
        if not storylines:
            return {"storylines_scanned": 0, "storylines_updated": 0}

        s_ids = [r["id"] for r in storylines]
        children_by_parent: dict[uuid.UUID, list[dict[str, Any]]] = defaultdict(list)
        for off in range(0, len(s_ids), 500):
            for ch in await conn.fetch(
                """
                SELECT id, parent_event_id, name, description, country_code, country_name, occurred_at
                FROM entity
                WHERE type = 'event' AND parent_event_id = ANY($1::uuid[])
                """,
                s_ids[off : off + 500],
            ):
                children_by_parent[ch["parent_event_id"]].append(dict(ch))

        people_by_story: dict[uuid.UUID, list[str]] = defaultdict(list)
        for off in range(0, len(s_ids), 500):
            for pr in await conn.fetch(
                """
                SELECT c.target_id AS sid, p.name AS pname
                FROM connection c
                JOIN entity p ON p.id = c.source_id
                WHERE c.target_id = ANY($1::uuid[])
                  AND c.label = 'ATTENDED'
                  AND p.type = 'person'
                  AND p.is_journalist = false
                ORDER BY c.weight DESC
                """,
                s_ids[off : off + 500],
            ):
                lst = people_by_story[pr["sid"]]
                if pr["pname"] not in lst and len(lst) < 4:
                    lst.append(str(pr["pname"]))

        rename_rows: list[tuple[uuid.UUID, str, str, str]] = []
        meta_ids: list[uuid.UUID] = []
        meta_descs: list[str] = []
        meta_i18ns: list[str] = []

        for st in storylines:
            sid = st["id"]
            members = children_by_parent.get(sid) or [dict(st)]
            top_people = people_by_story.get(sid, [])
            countries = {
                str(m["country_code"]).upper() for m in members if m.get("country_code")
            }
            modal_cc = (
                str(st["country_code"]).upper() if st.get("country_code") else None
            )
            modal_cn = st.get("country_name") or (
                _COUNTRY_DISPLAY_NAME.get(modal_cc) if modal_cc else None
            )
            earliest = st.get("occurred_at")
            size = str(st.get("event_size") or "minor")
            scope = str(st.get("event_scope") or "national")
            single_desc = (
                str(members[0].get("description") or "") if len(members) == 1 else None
            )

            new_title = synthesize_storyline_title(
                members,
                top_person_names=top_people,
                modal_country_code=modal_cc,
                earliest=earliest,
                target_language=lang,
            )
            new_desc = build_parent_description(
                size=size,
                scope=scope,
                subevent_count=len(members),
                country_count=len(countries),
                top_person_names=top_people,
                modal_country_name=modal_cn,
                single_event_description=single_desc,
                earliest=earliest,
                target_language=lang,
            )
            new_i18n = build_storyline_i18n_json(
                members,
                size=size,
                scope=scope,
                country_count=len(countries),
                top_person_names=top_people,
                modal_country_code=modal_cc,
                modal_country_name=modal_cn,
                single_event_description=single_desc,
                earliest=earliest,
                primary_language=lang,
                primary_title=new_title,
                primary_description=new_desc,
            )
            old_title = str(st.get("name") or "")
            if new_title != old_title:
                rename_rows.append((sid, new_title, new_desc, new_i18n))
            else:
                meta_ids.append(sid)
                meta_descs.append(new_desc)
                meta_i18ns.append(new_i18n)

        # 1. Bulk-update unchanged-name rows (never touches GIN trigram index -> 500 rows in ~20ms!)
        for off in range(0, len(meta_ids), 500):
            sl = slice(off, off + 500)
            if has_i18n:
                await conn.execute(
                    """
                    UPDATE entity AS e
                    SET description = u.descr, i18n_json = u.i18n
                    FROM unnest($1::uuid[], $2::text[], $3::text[]) AS u(id, descr, i18n)
                    WHERE e.id = u.id
                    """,
                    meta_ids[sl],
                    meta_descs[sl],
                    meta_i18ns[sl],
                )
            else:
                await conn.execute(
                    """
                    UPDATE entity AS e
                    SET description = u.descr
                    FROM unnest($1::uuid[], $2::text[]) AS u(id, descr)
                    WHERE e.id = u.id
                    """,
                    meta_ids[sl],
                    meta_descs[sl],
                )

        # 2. Single-row update ONLY when `name` actually changed (avoids CockroachDB O(K²) GIN lock contention)
        for sid, new_title, new_desc, new_i18n in rename_rows:
            if has_i18n:
                await conn.execute(
                    "UPDATE entity SET name = $2, description = $3, i18n_json = $4 WHERE id = $1",
                    sid,
                    new_title,
                    new_desc,
                    new_i18n,
                )
            else:
                await conn.execute(
                    "UPDATE entity SET name = $2, description = $3 WHERE id = $1",
                    sid,
                    new_title,
                    new_desc,
                )

        return {
            "empty_storylines_pruned": int(prune_res["empty_storylines_pruned"]),
            "storylines_scanned": len(storylines),
            "storylines_renamed": len(rename_rows),
            "storylines_metadata_updated": len(meta_ids),
            "storylines_updated": len(rename_rows) + len(meta_ids),
        }
    finally:
        await conn.close()


_REGEN_LOGGER = logging.getLogger("caatch_pipelines.storyline_regen")


def _parse_i18n_payload(raw: str | None) -> dict[str, Any]:
    if not raw:
        return {}
    try:
        parsed = json.loads(raw)
        return parsed if isinstance(parsed, dict) else {}
    except ValueError:
        return {}


async def regenerate_storyline_titles_llm_sql(
    database_url: str,
    *,
    llm_config: StorylineLLMConfig,
    min_subevents: int = 1,
    limit: int = 0,
    force: bool = False,
    concurrency: int | None = None,
    refresh_every: int = 80,
    on_batch_saved: Callable[[asyncpg.Connection, list[uuid.UUID]], Awaitable[None]]
    | None = None,
) -> dict[str, Any]:
    """Resumably regenerate active Storyline titles & summaries using the configured LLM (e.g., Qwen/Ollama).

    Orders by `subevent_count DESC, relevance_score DESC` so the highest-visibility homepage
    Storylines are rewritten first. Records `llm_provider` and `llm_model` inside `i18n_json`
    so re-runs skip already regenerated Storylines unless `force=True`.
    """
    t0 = time.perf_counter()
    lang = resolve_storyline_language(llm_config.target_language)
    eff_conc = max(1, min(16, int(concurrency or llm_config.concurrency or 4)))
    provider = build_storyline_llm_provider(llm_config)
    if not provider.is_llm:
        raise ValueError(
            f"regenerate_storyline_titles_llm_sql requires an LLM provider, got {llm_config.provider!r}"
        )

    dsn = (
        database_url.replace("cockroachdb+asyncpg://", "postgresql://")
        .replace("postgresql+asyncpg://", "postgresql://")
        .replace("cockroachdb://", "postgresql://")
    )
    conn = await asyncpg.connect(dsn)
    try:
        limit_clause = f"LIMIT {int(limit)}" if limit > 0 else ""
        rows = await conn.fetch(
            f"""
            SELECT id, name, description, country_code, country_name,
                   occurred_at, ended_at, event_size, event_scope,
                   subevent_count, i18n_json
            FROM entity
            WHERE type = 'event'
              AND is_parent_event = true
              AND origin != 'manual'
              AND subevent_count >= $1
            ORDER BY subevent_count DESC, relevance_score DESC, id ASC
            {limit_clause}
            """,
            max(1, int(min_subevents)),
        )

        pending: list[dict[str, Any]] = []
        skipped_already_llm = 0
        for r in rows:
            rec = dict(r)
            meta = _parse_i18n_payload(rec.get("i18n_json"))
            if (
                not force
                and meta.get("llm_model") == llm_config.model
                and meta.get("llm_lang") == lang
                and meta.get("llm_prompt_version") == STORYLINE_LLM_PROMPT_VERSION
            ):
                skipped_already_llm += 1
                continue
            pending.append(rec)

        if not pending:
            return {
                "provider": provider.name,
                "storylines_scanned": len(rows),
                "skipped_already_llm": skipped_already_llm,
                "storylines_regenerated": 0,
                "storylines_failed_validation": 0,
                "duration_ms": round((time.perf_counter() - t0) * 1000.0, 2),
            }

        s_ids = [r["id"] for r in pending]
        children_by_parent: dict[uuid.UUID, list[dict[str, Any]]] = defaultdict(list)
        child_ids_all: list[uuid.UUID] = []
        for off in range(0, len(s_ids), 500):
            for ch in await conn.fetch(
                """
                SELECT id, parent_event_id, name, description, country_code, country_name, occurred_at
                FROM entity
                WHERE type = 'event' AND parent_event_id = ANY($1::uuid[])
                ORDER BY relevance_score DESC, occurred_at DESC NULLS LAST
                """,
                s_ids[off : off + 500],
            ):
                d = dict(ch)
                bucket = children_by_parent[d["parent_event_id"]]
                if len(bucket) < 12:
                    bucket.append(d)
                    child_ids_all.append(d["id"])

        # For single/small Storylines, pull linked publication headlines for richer factual context
        pub_titles_by_event: dict[uuid.UUID, list[str]] = defaultdict(list)
        lookup_ev_ids = list(set(s_ids) | set(child_ids_all))
        for off in range(0, len(lookup_ev_ids), 500):
            for pr in await conn.fetch(
                """
                SELECT c.target_id AS ev_id, p.name AS pub_name
                FROM connection c
                JOIN entity p ON p.id = c.source_id
                WHERE c.target_id = ANY($1::uuid[])
                  AND c.label = 'MENTIONS'
                  AND p.type = 'publication'
                ORDER BY c.weight DESC
                """,
                lookup_ev_ids[off : off + 500],
            ):
                lst = pub_titles_by_event[pr["ev_id"]]
                pname = str(pr["pub_name"] or "").strip()
                if pname and pname not in lst and len(lst) < 6:
                    lst.append(pname)

        people_by_story: dict[uuid.UUID, list[str]] = defaultdict(list)
        person_ids_by_story: dict[uuid.UUID, list[uuid.UUID]] = defaultdict(list)
        for off in range(0, len(s_ids), 500):
            for pr in await conn.fetch(
                """
                SELECT c.target_id AS sid, p.id AS pid, p.name AS pname
                FROM connection c
                JOIN entity p ON p.id = c.source_id
                WHERE c.target_id = ANY($1::uuid[])
                  AND c.label = 'ATTENDED'
                  AND p.type = 'person'
                  AND p.is_journalist = false
                ORDER BY c.weight DESC
                """,
                s_ids[off : off + 500],
            ):
                sid = pr["sid"]
                person_ids_by_story[sid].append(pr["pid"])
                lst = people_by_story[sid]
                if pr["pname"] not in lst and len(lst) < 5:
                    lst.append(str(pr["pname"]))

        sem = asyncio.Semaphore(eff_conc)
        regenerated = 0
        failed_validation = 0
        updated_since_refresh = 0
        dirty_people: set[uuid.UUID] = set()

        async def _generate_one(
            st: dict[str, Any],
        ) -> tuple[dict[str, Any], StorylineNamingOutput | None]:
            sid = st["id"]
            members = children_by_parent.get(sid) or []
            headlines: list[str] = []
            seen_h: set[str] = set()
            for m in members:
                h = str(m.get("name") or "").strip()
                d_txt = str(m.get("description") or "").strip()
                # Append non-boilerplate sub-event snippet so Qwen has factual substance for rich descriptions
                if (
                    d_txt
                    and len(d_txt) >= 24
                    and d_txt.lower() != h.lower()
                    and not d_txt.lower().startswith(
                        ("historical event in ", "recent news event", "related events")
                    )
                ):
                    item_txt = f"{h} — {d_txt[:120]}"
                else:
                    item_txt = h
                if item_txt and item_txt.lower() not in seen_h:
                    headlines.append(item_txt)
                    seen_h.add(item_txt.lower())
            # Enrich with linked publication titles when few sub-event headlines exist
            if len(headlines) < 6:
                for ev_ref in [sid, *(m["id"] for m in members[:4])]:
                    for ph in pub_titles_by_event.get(ev_ref, ()):
                        if ph.lower() not in seen_h and len(headlines) < 10:
                            headlines.append(ph)
                            seen_h.add(ph.lower())
            if not headlines:
                headlines = [str(st.get("name") or "")]

            country_names: list[str] = []
            seen_c: set[str] = set()
            for src in (st, *members):
                cc = str(src.get("country_code") or "").upper()
                cn = str(
                    src.get("country_name") or _COUNTRY_DISPLAY_NAME.get(cc) or ""
                ).strip()
                if cn and cn not in seen_c:
                    country_names.append(cn)
                    seen_c.add(cn)

            inp = StorylineNamingInput(
                member_headlines=tuple(headlines[:10]),
                top_people=tuple(people_by_story.get(sid, ())[:5]),
                country_names=tuple(country_names[:6]),
                event_size=str(st.get("event_size") or "minor"),
                event_scope=str(st.get("event_scope") or "national"),
                subevent_count=int(st.get("subevent_count") or len(members) or 1),
                earliest=st.get("occurred_at"),
                latest=st.get("ended_at"),
                target_language=lang,
            )
            async with sem:
                out = await provider.generate(inp)
            return st, out

        chunk_size = max(16, eff_conc * 6)
        for off in range(0, len(pending), chunk_size):
            batch = pending[off : off + chunk_size]
            results = await asyncio.gather(*(_generate_one(st) for st in batch))
            for st, out in results:
                if out is None:
                    failed_validation += 1
                    continue
                sid = st["id"]
                new_title = out.title
                new_desc = out.description or str(st.get("description") or "")
                i18n_data = _parse_i18n_payload(st.get("i18n_json"))
                i18n_data[lang] = {"name": new_title, "description": new_desc}
                i18n_data["llm_provider"] = out.provider
                i18n_data["llm_model"] = llm_config.model
                i18n_data["llm_lang"] = lang
                i18n_data["llm_prompt_version"] = STORYLINE_LLM_PROMPT_VERSION
                i18n_data["llm_subevent_count"] = int(st.get("subevent_count") or 1)
                new_i18n_json = json.dumps(i18n_data, ensure_ascii=False)

                for attempt in range(4):
                    try:
                        await conn.execute(
                            "UPDATE entity SET name = $2, description = $3, i18n_json = $4 WHERE id = $1",
                            sid,
                            new_title,
                            new_desc,
                            new_i18n_json,
                        )
                        break
                    except asyncpg.PostgresError:
                        if attempt >= 3:
                            raise
                        await asyncio.sleep(0.1 * (attempt + 1))

                regenerated += 1
                updated_since_refresh += 1
                dirty_people.update(person_ids_by_story.get(sid, ()))

            elapsed_s = time.perf_counter() - t0
            rate = (off + len(batch)) / max(elapsed_s, 0.1)
            _REGEN_LOGGER.info(
                "Regenerated %d/%d Storylines (ok=%d, skipped_val=%d, %.2f/s)",
                min(off + len(batch), len(pending)),
                len(pending),
                regenerated,
                failed_validation,
                rate,
            )

            if (
                on_batch_saved is not None
                and refresh_every > 0
                and updated_since_refresh >= refresh_every
            ):
                await on_batch_saved(conn, sorted(dirty_people))
                dirty_people.clear()
                updated_since_refresh = 0

        if on_batch_saved is not None and dirty_people:
            await on_batch_saved(conn, sorted(dirty_people))

        return {
            "provider": provider.name,
            "storylines_scanned": len(rows),
            "skipped_already_llm": skipped_already_llm,
            "storylines_regenerated": regenerated,
            "storylines_failed_validation": failed_validation,
            "duration_ms": round((time.perf_counter() - t0) * 1000.0, 2),
        }
    finally:
        await provider.aclose()
        await conn.close()
