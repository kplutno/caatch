"""Locale-ready Storyline title/description unification and multi-language packs.

Unifies all artificial Storyline titles & summaries into a single canonical language
(default: English `"en"`), while keeping the localization layer cleanly extensible
so future UI languages (`"pl"`, `"de"`, `"fr"`, `"es"`, etc.) can be generated
alongside English into `entity.i18n_json` and served on demand via `?lang=<locale>`.
"""

from __future__ import annotations

import os
import re
from dataclasses import dataclass

DEFAULT_STORYLINE_LANGUAGE = "en"
SUPPORTED_STORYLINE_LOCALES: tuple[str, ...] = ("en", "pl")

LANGUAGE_DISPLAY_NAMES: dict[str, str] = {
    "en": "English",
    "pl": "Polish",
    "de": "German",
    "fr": "French",
    "es": "Spanish",
    "it": "Italian",
}

# Characters that indicate non-English European or non-Latin text (excluding common
# English typographic punctuation such as smart quotes, en/em dashes, ellipses, currency).
_NON_ENGLISH_LETTER_RE = re.compile(
    r"[ąćęłńóśźżĄĆĘŁŃÓŚŹŻäöüßÄÖÜéèêëàâîïôùûçÉÈÊËÀÂÎÏÔÙÛÇñáíóú¡¿ÑÁÍÓÚ"
    r"åøæÅØÆčďěňřšťůžČĎĚŇŘŠŤŮŽăâîșțĂÂÎȘȚşğıİŞĞıćđžšČĆĐŽŠ"
    r"\u0400-\u04FF\u0370-\u03FF\u0590-\u05FF\u0600-\u06FF\u4E00-\u9FFF]"
)

# High-frequency non-English function words (ASCII-only check catches diacritic-stripped
# foreign headlines too, e.g. Polish "ws. Ukrainy", Spanish "tras aprobarse el", German "und der").
_NON_ENGLISH_STOPWORDS: frozenset[str] = frozenset(
    {
        # Polish
        "nie",
        "jest",
        "oraz",
        "przez",
        "dla",
        "nad",
        "pod",
        "przed",
        "poza",
        "tylko",
        "tego",
        "ktory",
        "ktora",
        "ktore",
        "rzadu",
        "rzad",
        "polski",
        "polsce",
        "polacy",
        "tuska",
        "tuskowi",
        "kaczynski",
        "nawrockim",
        "nawrocki",
        "sejm",
        "sejmu",
        "ws",
        "bedzie",
        "maja",
        "mowi",
        "ostrzegaja",
        "apeluja",
        "wydali",
        "oswiadczenie",
        "obywatele",
        "skutkami",
        "przegrana",
        "bitwa",
        "porozmawiac",
        "wyrazne",
        "swieta",
        "odpuscili",
        "ambasadorem",
        "dogadalem",
        "pielegniarki",
        "wladze",
        "kuby",
        "kube",
        # German
        "der",
        "die",
        "das",
        "und",
        "mit",
        "von",
        "auf",
        "fur",
        "aus",
        "den",
        "des",
        "nicht",
        "wird",
        "sind",
        "nach",
        "uber",
        "gegen",
        "fordert",
        "warnt",
        "regierung",
        "bundestag",
        "kanzler",
        # French
        "les",
        "pour",
        "avec",
        "dans",
        "sur",
        "par",
        "une",
        "est",
        "sont",
        "aux",
        "mais",
        "chez",
        "entre",
        "contre",
        "apres",
        "selon",
        "gouvernement",
        "ministre",
        # Spanish / Portuguese
        "los",
        "las",
        "del",
        "por",
        "con",
        "para",
        "tras",
        "una",
        "sobre",
        "contra",
        "hacia",
        "como",
        "pero",
        "mantiene",
        "pulso",
        "ayuntamiento",
        "aprobarse",
        "gobierno",
        "espanol",
        "estados",
        "unidos",
        "nao",
        "pelo",
        "pela",
        # Italian
        "che",
        "per",
        "della",
        "delle",
        "degli",
        "nella",
        "sono",
        "dalla",
        "verso",
        "governo",
        "senato",
        # Nordic / Dutch
        "och",
        "att",
        "som",
        "med",
        "till",
        "fran",
        "har",
        "inte",
        "efter",
        "igen",
        "voor",
        "niet",
        "maar",
        "ook",
        "deze",
        "wordt",
        "naar",
        # Balkan / Baltic / Turkish / Czech / Slovak / Hungarian / Romanian
        "qeveria",
        "amerikane",
        "ponoci",
        "zagorela",
        "hisa",
        "bir",
        "icin",
        "olarak",
        "veya",
        "hogy",
        "nem",
        "egy",
        "vagy",
        "pentru",
        "care",
        "sunt",
        "dupa",
        "proti",
        "jsou",
        "bude",
        "ktery",
        "ktera",
    }
)

_ENGLISH_STRONG_WORDS: frozenset[str] = frozenset(
    {
        "the",
        "and",
        "for",
        "with",
        "from",
        "that",
        "this",
        "over",
        "after",
        "into",
        "about",
        "says",
        "said",
        "will",
        "would",
        "could",
        "should",
        "have",
        "has",
        "had",
        "been",
        "were",
        "was",
        "are",
        "not",
        "but",
        "amid",
        "against",
        "between",
        "under",
        "before",
        "during",
        "while",
        "their",
        "they",
        "his",
        "her",
        "its",
        "who",
        "what",
        "when",
        "where",
        "why",
        "how",
        "new",
        "us",
        "uk",
        "eu",
        "nato",
        "president",
        "minister",
        "government",
        "parliament",
        "senate",
        "house",
        "court",
        "bill",
        "law",
        "policy",
        "talks",
        "deal",
        "strike",
        "strikes",
        "war",
        "peace",
        "election",
        "vote",
        "votes",
        "polls",
        "report",
        "reports",
        "backs",
        "faces",
        "warns",
        "urges",
        "seeks",
        "plans",
        "weighs",
        "declares",
        "signs",
        "veto",
        "healthcare",
        "public",
        "services",
        "developments",
        "storyline",
        "diplomatic",
        "diplomacy",
        "affairs",
        "foreign",
        "emergency",
        "incident",
        "incidents",
        "political",
        "regional",
        "national",
        "international",
        "global",
        "economic",
        "fiscal",
        "energy",
        "climate",
        "sanctions",
        "trade",
        "summit",
        "elections",
        "campaign",
        "presidential",
        "parliamentary",
        "legal",
        "security",
        "defense",
        "military",
        "ceasefire",
        "protests",
        "unrest",
        "border",
        "migration",
        "governance",
        "local",
        "policing",
        "crime",
        "weather",
        "disasters",
        "fire",
        "technology",
        "cyberattacks",
        "opinion",
        "royal",
        "family",
        "controversy",
        "shooting",
        "airspace",
        "incursion",
        "major",
        "key",
        "ongoing",
        "developing",
    }
)

_ASCII_WORD_RE = re.compile(r"[a-zA-Z]+")


def resolve_storyline_language(lang: str | None = None) -> str:
    """Resolve active Storyline target language (defaults to `CAATCH_STORYLINE_LANGUAGE` or `'en'`)."""
    raw = (
        lang
        or os.getenv("CAATCH_STORYLINE_LANGUAGE", DEFAULT_STORYLINE_LANGUAGE)
        or DEFAULT_STORYLINE_LANGUAGE
    )
    clean = raw.strip().lower().split("-")[0].split("_")[0]
    return clean if clean in LANGUAGE_DISPLAY_NAMES else DEFAULT_STORYLINE_LANGUAGE


def is_likely_english(text: str | None) -> bool:
    """Return True only when `text` is confidently English (rejects Polish/European/non-Latin strings)."""
    if not text or not text.strip():
        return False
    s = text.strip()
    if _NON_ENGLISH_LETTER_RE.search(s):
        return False
    words = [w.lower() for w in _ASCII_WORD_RE.findall(s)]
    if not words:
        return False
    foreign_hits = sum(1 for w in words if w in _NON_ENGLISH_STOPWORDS)
    if foreign_hits >= 1:
        return False
    en_hits = sum(1 for w in words if w in _ENGLISH_STRONG_WORDS)
    # Short 2-3 word proper-noun labels (e.g. "US Military Strikes") pass if no foreign stopwords;
    # longer headlines (>= 5 words) must contain at least 1 strong English marker.
    return not (len(words) >= 5 and en_hits == 0)


@dataclass(frozen=True)
class StorylineLocalePack:
    """Language pack for synthesizing artificial Storyline titles & 1-sentence descriptions."""

    code: str
    developing_fallback: str
    developments_word: str
    political_regional_suffix: str
    regional_developments_suffix: str
    key_developments_suffix: str
    major_prefix: str
    regional_political_fallback: str
    geo_names: dict[str, str]
    theme_names: dict[str, str]
    scope_names: dict[str, str]

    def localize_geo(self, canonical_en: str) -> str:
        return self.geo_names.get(canonical_en, canonical_en)

    def localize_theme(self, canonical_theme_en: str) -> str:
        return self.theme_names.get(canonical_theme_en, canonical_theme_en)

    def localize_scope(self, scope: str) -> str:
        return self.scope_names.get(scope, scope)

    def format_description(
        self,
        *,
        size: str = "medium",
        scope: str,
        subevent_count: int,
        country_count: int,
        top_person_names: tuple[str, ...],
        modal_country_name: str | None = None,
        earliest_label: str | None = None,
    ) -> str:
        names = [n.strip() for n in top_person_names if n and n.strip()][:3]
        loc_scope = self.localize_scope(scope)
        loc_country = (
            self.localize_geo(modal_country_name) if modal_country_name else None
        )
        size_norm = (size or "medium").strip().lower()

        if self.code == "pl":
            people_clause = ""
            if len(names) == 1:
                people_clause = f" z udziałem {names[0]}"
            elif len(names) == 2:
                people_clause = f" z udziałem {names[0]} i {names[1]}"
            elif len(names) >= 3:
                people_clause = f" z udziałem {names[0]}, {names[1]} i {names[2]}"

            pl_lead = "Główny wątek" if size_norm == "major" else "Wątek"
            if subevent_count <= 1:
                where = f" ({loc_country})" if loc_country else ""
                when = f" [{earliest_label}]" if earliest_label else ""
                return (
                    f"Odnotowane wydarzenie ({loc_scope}){where}{people_clause}{when}."[
                        :155
                    ]
                )
            if country_count >= 2:
                return f"{pl_lead} ({loc_scope}) łączący {subevent_count} wydarzeń z {country_count} krajów{people_clause}."[
                    :155
                ]
            where = f" ({loc_country})" if loc_country else ""
            return f"{pl_lead} ({loc_scope}) łączący {subevent_count} powiązanych wydarzeń{where}{people_clause}."[
                :155
            ]

        # Default: crisp plain English
        people_clause = ""
        if len(names) == 1:
            people_clause = f" involving {names[0]}"
        elif len(names) == 2:
            people_clause = f" involving {names[0]} and {names[1]}"
        elif len(names) >= 3:
            people_clause = f" involving {names[0]}, {names[1]}, and {names[2]}"

        en_lead = "Major" if size_norm == "major" else "Ongoing"
        if subevent_count <= 1:
            where = f" in {loc_country}" if loc_country else ""
            when = f" ({earliest_label})" if earliest_label else ""
            return f"Recorded {loc_scope} event{where}{people_clause}{when}."[:155]
        if country_count >= 2:
            return f"{en_lead} {loc_scope} storyline tracking {subevent_count} developments across {country_count} countries{people_clause}."[
                :155
            ]
        where = f" in {loc_country}" if loc_country else ""
        return f"{en_lead} {loc_scope} storyline tracking {subevent_count} related developments{where}{people_clause}."[
            :155
        ]


LOCALE_PACKS: dict[str, StorylineLocalePack] = {
    "en": StorylineLocalePack(
        code="en",
        developing_fallback="Developing Storyline",
        developments_word="Developments",
        political_regional_suffix="Political & Regional Developments",
        regional_developments_suffix="Regional Developments",
        key_developments_suffix="Key Developments",
        major_prefix="Major",
        regional_political_fallback="Regional Political Developments",
        geo_names={},
        theme_names={},
        scope_names={
            "local": "local",
            "national": "national",
            "international": "international",
            "global": "global",
        },
    ),
    "pl": StorylineLocalePack(
        code="pl",
        developing_fallback="Rozwijający się wątek",
        developments_word="Wydarzenia",
        political_regional_suffix="Wydarzenia polityczne i regionalne",
        regional_developments_suffix="Wydarzenia regionalne",
        key_developments_suffix="Kluczowe wydarzenia",
        major_prefix="Główne",
        regional_political_fallback="Regionalne wydarzenia polityczne",
        geo_names={
            "US": "USA",
            "United States": "USA",
            "UK": "Wielka Brytania",
            "United Kingdom": "Wielka Brytania",
            "Poland": "Polska",
            "Germany": "Niemcy",
            "France": "Francja",
            "Ukraine": "Ukraina",
            "Russia": "Rosja",
            "Cuba": "Kuba",
            "Spain": "Hiszpania",
            "Italy": "Włochy",
            "EU": "UE",
            "Europe": "Europa",
            "China": "Chiny",
            "Israel": "Izrael",
            "Iran": "Iran",
            "Finland": "Finlandia",
            "Sweden": "Szwecja",
            "Turkey": "Turcja",
            "Czechia": "Czechy",
            "Hungary": "Węgry",
            "Romania": "Rumunia",
            "Slovakia": "Słowacja",
            "Lithuania": "Litwa",
            "Estonia": "Estonia",
            "Latvia": "Łotwa",
            "Belarus": "Białoruś",
            "Ireland": "Irlandia",
            "Greece": "Grecja",
            "Netherlands": "Holandia",
            "Belgium": "Belgia",
            "Austria": "Austria",
            "Switzerland": "Szwajcaria",
            "Portugal": "Portugalia",
            "Norway": "Norwegia",
            "Denmark": "Dania",
            "Canada": "Kanada",
            "Mexico": "Meksyk",
            "Venezuela": "Wenezuela",
            "Albania": "Albania",
            "Slovenia": "Słowenia",
            "Serbia": "Serbia",
        },
        theme_names={
            "Military Strikes": "Ataki militarne",
            "Airspace Incursion": "Naruszenie przestrzeni powietrznej",
            "Ceasefire & Peace Talks": "Rozmowy pokojowe i zawieszenie broni",
            "Sanctions & Trade Policy": "Sankcje i polityka handlowa",
            "Presidential Campaign": "Kampania prezydencka",
            "Diplomatic Summit": "Szczyt dyplomatyczny",
            "Defense & Security Policy": "Polityka obronna i bezpieczeństwa",
            "Energy & Climate Policy": "Polityka energetyczna i klimatyczna",
            "Cyberattacks": "Cyberataki",
            "Parliamentary & Legal Developments": "Wydarzenia parlamentarne i prawne",
            "Government Unrest": "Napięcia rządowe i protesty",
            "Foreign Affairs & Diplomacy": "Sprawy zagraniczne i dyplomacja",
            "AI & Technology Policy": "Polityka AI i technologii",
            "Healthcare & Public Services": "Ochrona zdrowia i usługi publiczne",
            "Economic & Fiscal Policy": "Polityka gospodarcza i budżetowa",
            "Migration & Border Policy": "Polityka migracyjna i graniczna",
            "Public Opinion & Polls": "Sondaże i opinia publiczna",
            "Crime & Policing": "Przestępczość i bezpieczeństwo",
            "Severe Weather & Disasters": "Ekstremalna pogoda i klęski żywiołowe",
            "Fire & Emergency Incidents": "Pożary i zdarzenia nadzwyczajne",
            "Local Governance": "Samorząd i administracja lokalna",
            "Royal Family Controversy": "Kontrowersje wokół rodziny królewskiej",
            "Shooting Incident": "Strzelanina",
        },
        scope_names={
            "local": "lokalny",
            "national": "krajowy",
            "international": "międzynarodowy",
            "global": "globalny",
        },
    ),
}


def get_locale_pack(lang: str | None = None) -> StorylineLocalePack:
    code = resolve_storyline_language(lang)
    return LOCALE_PACKS.get(code, LOCALE_PACKS["en"])
