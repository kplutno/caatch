"""Global country registry and extensible geopolitical scope definitions.

Covers countries worldwide with ISO-2, ISO-3, FIPS-10-4 (used by GDELT ActionGeo),
canonical English names, continent/region tags, and Wikidata QIDs so any filter
specification compiles cleanly to Wikidata SPARQL, GDELT 2.0, and future sources.
"""

from dataclasses import dataclass


@dataclass(frozen=True)
class CountryInfo:
    iso2: str
    iso3: str
    fips: str
    name: str
    continent: str
    wikidata_qid: str


# Comprehensive world country catalog (ISO-2, ISO-3, FIPS-10-4, Name, Continent, Wikidata QID)
COUNTRIES: tuple[CountryInfo, ...] = (
    # ── Europe (EU, NATO-Europe, non-EU/NATO Europe) ─────────────────────────
    CountryInfo("AL", "ALB", "AL", "Albania", "EUROPE", "Q222"),
    CountryInfo("AD", "AND", "AN", "Andorra", "EUROPE", "Q228"),
    CountryInfo("AT", "AUT", "AU", "Austria", "EUROPE", "Q40"),
    CountryInfo("BY", "BLR", "BO", "Belarus", "EUROPE", "Q184"),
    CountryInfo("BE", "BEL", "BE", "Belgium", "EUROPE", "Q31"),
    CountryInfo("BA", "BIH", "BK", "Bosnia and Herzegovina", "EUROPE", "Q225"),
    CountryInfo("BG", "BGR", "BU", "Bulgaria", "EUROPE", "Q219"),
    CountryInfo("HR", "HRV", "HR", "Croatia", "EUROPE", "Q224"),
    CountryInfo("CY", "CYP", "CY", "Cyprus", "EUROPE", "Q229"),
    CountryInfo("CZ", "CZE", "EZ", "Czechia", "EUROPE", "Q213"),
    CountryInfo("DK", "DNK", "DA", "Denmark", "EUROPE", "Q35"),
    CountryInfo("EE", "EST", "EN", "Estonia", "EUROPE", "Q191"),
    CountryInfo("FI", "FIN", "FI", "Finland", "EUROPE", "Q33"),
    CountryInfo("FR", "FRA", "FR", "France", "EUROPE", "Q142"),
    CountryInfo("DE", "DEU", "GM", "Germany", "EUROPE", "Q183"),
    CountryInfo("GR", "GRC", "GR", "Greece", "EUROPE", "Q41"),
    CountryInfo("HU", "HUN", "HU", "Hungary", "EUROPE", "Q28"),
    CountryInfo("IS", "ISL", "IC", "Iceland", "EUROPE", "Q189"),
    CountryInfo("IE", "IRL", "EI", "Ireland", "EUROPE", "Q27"),
    CountryInfo("IT", "ITA", "IT", "Italy", "EUROPE", "Q38"),
    CountryInfo("XK", "XKX", "KV", "Kosovo", "EUROPE", "Q1246"),
    CountryInfo("LV", "LVA", "LG", "Latvia", "EUROPE", "Q211"),
    CountryInfo("LI", "LIE", "LS", "Liechtenstein", "EUROPE", "Q347"),
    CountryInfo("LT", "LTU", "LH", "Lithuania", "EUROPE", "Q37"),
    CountryInfo("LU", "LUX", "LU", "Luxembourg", "EUROPE", "Q32"),
    CountryInfo("MT", "MLT", "MT", "Malta", "EUROPE", "Q233"),
    CountryInfo("MD", "MDA", "MD", "Moldova", "EUROPE", "Q217"),
    CountryInfo("MC", "MCO", "MN", "Monaco", "EUROPE", "Q235"),
    CountryInfo("ME", "MNE", "MJ", "Montenegro", "EUROPE", "Q236"),
    CountryInfo("NL", "NLD", "NL", "Netherlands", "EUROPE", "Q55"),
    CountryInfo("MK", "MKD", "MK", "North Macedonia", "EUROPE", "Q221"),
    CountryInfo("NO", "NOR", "NO", "Norway", "EUROPE", "Q20"),
    CountryInfo("PL", "POL", "PL", "Poland", "EUROPE", "Q36"),
    CountryInfo("PT", "PRT", "PO", "Portugal", "EUROPE", "Q45"),
    CountryInfo("RO", "ROU", "RO", "Romania", "EUROPE", "Q218"),
    CountryInfo("RU", "RUS", "RS", "Russia", "EUROPE", "Q159"),
    CountryInfo("SM", "SMR", "SM", "San Marino", "EUROPE", "Q238"),
    CountryInfo("RS", "SRB", "RI", "Serbia", "EUROPE", "Q403"),
    CountryInfo("SK", "SVK", "LO", "Slovakia", "EUROPE", "Q214"),
    CountryInfo("SI", "SVN", "SI", "Slovenia", "EUROPE", "Q215"),
    CountryInfo("ES", "ESP", "SP", "Spain", "EUROPE", "Q29"),
    CountryInfo("SE", "SWE", "SW", "Sweden", "EUROPE", "Q34"),
    CountryInfo("CH", "CHE", "SZ", "Switzerland", "EUROPE", "Q39"),
    CountryInfo("TR", "TUR", "TU", "Turkey", "EUROPE", "Q43"),
    CountryInfo("UA", "UKR", "UP", "Ukraine", "EUROPE", "Q212"),
    CountryInfo("GB", "GBR", "UK", "United Kingdom", "EUROPE", "Q145"),
    CountryInfo("VA", "VAT", "VT", "Vatican City", "EUROPE", "Q237"),
    # ── North America ────────────────────────────────────────────────────────
    CountryInfo("US", "USA", "US", "United States", "NORTH_AMERICA", "Q30"),
    CountryInfo("CA", "CAN", "CA", "Canada", "NORTH_AMERICA", "Q16"),
    CountryInfo("MX", "MEX", "MX", "Mexico", "NORTH_AMERICA", "Q96"),
    CountryInfo("CU", "CUB", "CU", "Cuba", "NORTH_AMERICA", "Q241"),
    CountryInfo("DO", "DOM", "DR", "Dominican Republic", "NORTH_AMERICA", "Q786"),
    CountryInfo("GT", "GTM", "GT", "Guatemala", "NORTH_AMERICA", "Q774"),
    CountryInfo("HN", "HND", "HO", "Honduras", "NORTH_AMERICA", "Q783"),
    CountryInfo("CR", "CRI", "CS", "Costa Rica", "NORTH_AMERICA", "Q800"),
    CountryInfo("PA", "PAN", "PM", "Panama", "NORTH_AMERICA", "Q804"),
    CountryInfo("JM", "JAM", "JM", "Jamaica", "NORTH_AMERICA", "Q766"),
    CountryInfo("HT", "HTI", "HA", "Haiti", "NORTH_AMERICA", "Q790"),
    CountryInfo("SV", "SLV", "ES", "El Salvador", "NORTH_AMERICA", "Q792"),
    CountryInfo("NI", "NIC", "NU", "Nicaragua", "NORTH_AMERICA", "Q811"),
    # ── South America ────────────────────────────────────────────────────────
    CountryInfo("AR", "ARG", "AR", "Argentina", "SOUTH_AMERICA", "Q414"),
    CountryInfo("BO", "BOL", "BL", "Bolivia", "SOUTH_AMERICA", "Q750"),
    CountryInfo("BR", "BRA", "BR", "Brazil", "SOUTH_AMERICA", "Q155"),
    CountryInfo("CL", "CHL", "CI", "Chile", "SOUTH_AMERICA", "Q298"),
    CountryInfo("CO", "COL", "CO", "Colombia", "SOUTH_AMERICA", "Q739"),
    CountryInfo("EC", "ECU", "EC", "Ecuador", "SOUTH_AMERICA", "Q736"),
    CountryInfo("PY", "PRY", "PA", "Paraguay", "SOUTH_AMERICA", "Q733"),
    CountryInfo("PE", "PER", "PE", "Peru", "SOUTH_AMERICA", "Q419"),
    CountryInfo("UY", "URY", "UY", "Uruguay", "SOUTH_AMERICA", "Q77"),
    CountryInfo("VE", "VEN", "VE", "Venezuela", "SOUTH_AMERICA", "Q717"),
    # ── Asia & Middle East ───────────────────────────────────────────────────
    CountryInfo("AF", "AFG", "AF", "Afghanistan", "ASIA", "Q889"),
    CountryInfo("AM", "ARM", "AM", "Armenia", "ASIA", "Q399"),
    CountryInfo("AZ", "AZE", "AJ", "Azerbaijan", "ASIA", "Q227"),
    CountryInfo("BH", "BHR", "BA", "Bahrain", "MIDDLE_EAST", "Q398"),
    CountryInfo("BD", "BGD", "BG", "Bangladesh", "ASIA", "Q902"),
    CountryInfo("KH", "KHM", "CB", "Cambodia", "ASIA", "Q424"),
    CountryInfo("CN", "CHN", "CH", "China", "ASIA", "Q148"),
    CountryInfo("GE", "GEO", "GG", "Georgia", "ASIA", "Q230"),
    CountryInfo("IN", "IND", "IN", "India", "ASIA", "Q668"),
    CountryInfo("ID", "IDN", "ID", "Indonesia", "ASIA", "Q252"),
    CountryInfo("IR", "IRN", "IR", "Iran", "MIDDLE_EAST", "Q794"),
    CountryInfo("IQ", "IRQ", "IZ", "Iraq", "MIDDLE_EAST", "Q796"),
    CountryInfo("IL", "ISR", "IS", "Israel", "MIDDLE_EAST", "Q801"),
    CountryInfo("JP", "JPN", "JA", "Japan", "ASIA", "Q17"),
    CountryInfo("JO", "JOR", "JO", "Jordan", "MIDDLE_EAST", "Q810"),
    CountryInfo("KZ", "KAZ", "KZ", "Kazakhstan", "ASIA", "Q232"),
    CountryInfo("KW", "KWT", "KU", "Kuwait", "MIDDLE_EAST", "Q817"),
    CountryInfo("KG", "KGZ", "KG", "Kyrgyzstan", "ASIA", "Q813"),
    CountryInfo("LA", "LAO", "LA", "Laos", "ASIA", "Q819"),
    CountryInfo("LB", "LBN", "LE", "Lebanon", "MIDDLE_EAST", "Q822"),
    CountryInfo("MY", "MYS", "MY", "Malaysia", "ASIA", "Q833"),
    CountryInfo("MN", "MNG", "MG", "Mongolia", "ASIA", "Q711"),
    CountryInfo("MM", "MMR", "BM", "Myanmar", "ASIA", "Q836"),
    CountryInfo("NP", "NPL", "NP", "Nepal", "ASIA", "Q837"),
    CountryInfo("KP", "PRK", "KN", "North Korea", "ASIA", "Q423"),
    CountryInfo("OM", "OMN", "MU", "Oman", "MIDDLE_EAST", "Q842"),
    CountryInfo("PK", "PAK", "PK", "Pakistan", "ASIA", "Q843"),
    CountryInfo("PS", "PSE", "WE", "Palestine", "MIDDLE_EAST", "Q219060"),
    CountryInfo("PH", "PHL", "RP", "Philippines", "ASIA", "Q928"),
    CountryInfo("QA", "QAT", "QA", "Qatar", "MIDDLE_EAST", "Q846"),
    CountryInfo("SA", "SAU", "SA", "Saudi Arabia", "MIDDLE_EAST", "Q851"),
    CountryInfo("SG", "SGP", "SN", "Singapore", "ASIA", "Q334"),
    CountryInfo("KR", "KOR", "KS", "South Korea", "ASIA", "Q884"),
    CountryInfo("LK", "LKA", "CE", "Sri Lanka", "ASIA", "Q854"),
    CountryInfo("SY", "SYR", "SY", "Syria", "MIDDLE_EAST", "Q858"),
    CountryInfo("TW", "TWN", "TW", "Taiwan", "ASIA", "Q865"),
    CountryInfo("TJ", "TJK", "TI", "Tajikistan", "ASIA", "Q863"),
    CountryInfo("TH", "THA", "TH", "Thailand", "ASIA", "Q869"),
    CountryInfo("TM", "TKM", "TX", "Turkmenistan", "ASIA", "Q874"),
    CountryInfo("AE", "ARE", "AE", "United Arab Emirates", "MIDDLE_EAST", "Q878"),
    CountryInfo("UZ", "UZB", "UZ", "Uzbekistan", "ASIA", "Q265"),
    CountryInfo("VN", "VNM", "VM", "Vietnam", "ASIA", "Q881"),
    CountryInfo("YE", "YEM", "YM", "Yemen", "MIDDLE_EAST", "Q805"),
    # ── Africa ───────────────────────────────────────────────────────────────
    CountryInfo("DZ", "DZA", "AG", "Algeria", "AFRICA", "Q262"),
    CountryInfo("AO", "AGO", "AO", "Angola", "AFRICA", "Q916"),
    CountryInfo("CM", "CMR", "CM", "Cameroon", "AFRICA", "Q1009"),
    CountryInfo(
        "CD", "COD", "CG", "Democratic Republic of the Congo", "AFRICA", "Q974"
    ),
    CountryInfo("EG", "EGY", "EG", "Egypt", "AFRICA", "Q79"),
    CountryInfo("ET", "ETH", "ET", "Ethiopia", "AFRICA", "Q115"),
    CountryInfo("GH", "GHA", "GH", "Ghana", "AFRICA", "Q117"),
    CountryInfo("CI", "CIV", "IV", "Ivory Coast", "AFRICA", "Q1008"),
    CountryInfo("KE", "KEN", "KE", "Kenya", "AFRICA", "Q114"),
    CountryInfo("LY", "LBY", "LY", "Libya", "AFRICA", "Q1016"),
    CountryInfo("MA", "MAR", "MO", "Morocco", "AFRICA", "Q1028"),
    CountryInfo("MZ", "MOZ", "MZ", "Mozambique", "AFRICA", "Q1029"),
    CountryInfo("NG", "NGA", "NI", "Nigeria", "AFRICA", "Q1033"),
    CountryInfo("RW", "RWA", "RW", "Rwanda", "AFRICA", "Q1037"),
    CountryInfo("SN", "SEN", "SG", "Senegal", "AFRICA", "Q1041"),
    CountryInfo("SO", "SOM", "SO", "Somalia", "AFRICA", "Q1045"),
    CountryInfo("ZA", "ZAF", "SF", "South Africa", "AFRICA", "Q258"),
    CountryInfo("SS", "SSD", "OD", "South Sudan", "AFRICA", "Q958"),
    CountryInfo("SD", "SDN", "SU", "Sudan", "AFRICA", "Q1049"),
    CountryInfo("TZ", "TZA", "TZ", "Tanzania", "AFRICA", "Q924"),
    CountryInfo("TN", "TUN", "TS", "Tunisia", "AFRICA", "Q948"),
    CountryInfo("UG", "UGA", "UG", "Uganda", "AFRICA", "Q1036"),
    CountryInfo("ZM", "ZMB", "ZA", "Zambia", "AFRICA", "Q953"),
    CountryInfo("ZW", "ZWE", "ZI", "Zimbabwe", "AFRICA", "Q954"),
    # ── Oceania ──────────────────────────────────────────────────────────────
    CountryInfo("AU", "AUS", "AS", "Australia", "OCEANIA", "Q408"),
    CountryInfo("FJ", "FJI", "FJ", "Fiji", "OCEANIA", "Q712"),
    CountryInfo("NZ", "NZL", "NZ", "New Zealand", "OCEANIA", "Q664"),
    CountryInfo("PG", "PNG", "PP", "Papua New Guinea", "OCEANIA", "Q691"),
)

COUNTRY_BY_ISO2: dict[str, CountryInfo] = {c.iso2: c for c in COUNTRIES}
COUNTRY_BY_ISO3: dict[str, CountryInfo] = {c.iso3: c for c in COUNTRIES}
COUNTRY_BY_FIPS: dict[str, CountryInfo] = {c.fips: c for c in COUNTRIES}
COUNTRY_BY_QID: dict[str, CountryInfo] = {c.wikidata_qid: c for c in COUNTRIES}
COUNTRY_BY_NAME_LOWER: dict[str, CountryInfo] = {c.name.lower(): c for c in COUNTRIES}

# Extra historical/alias Wikidata QIDs -> modern ISO-2 country mapping
HISTORICAL_COUNTRY_QIDS: dict[str, str] = {
    "Q15180": "RU",  # Soviet Union
    "Q713750": "DE",  # West Germany
    "Q16957": "DE",  # East Germany
    "Q33946": "CZ",  # Czechoslovakia
    "Q36704": "RS",  # Yugoslavia
    "Q211274": "PL",  # Polish People's Republic
    "Q207272": "PL",  # Second Polish Republic
    "Q174193": "GB",  # United Kingdom of Great Britain and Ireland
    "Q43287": "DE",  # German Empire
    "Q7318": "DE",  # Nazi Germany
    "Q41304": "DE",  # Weimar Republic
    "Q172579": "IT",  # Kingdom of Italy
    "Q34266": "RU",  # Russian Empire
    "Q12560": "TR",  # Ottoman Empire
    "Q28513": "AT",  # Austria-Hungary
}

# Built-in composable geopolitical & geographic scopes (extensible via YAML custom_scopes)
BUILTIN_SCOPES: dict[str, tuple[str, ...]] = {
    # 27 EU Member States
    "EU": (
        "AT",
        "BE",
        "BG",
        "HR",
        "CY",
        "CZ",
        "DK",
        "EE",
        "FI",
        "FR",
        "DE",
        "GR",
        "HU",
        "IE",
        "IT",
        "LV",
        "LT",
        "LU",
        "MT",
        "NL",
        "PL",
        "PT",
        "RO",
        "SK",
        "SI",
        "ES",
        "SE",
    ),
    # 32 NATO Member States (including Finland & Sweden)
    "NATO": (
        "AL",
        "BE",
        "BG",
        "CA",
        "HR",
        "CZ",
        "DK",
        "EE",
        "FI",
        "FR",
        "DE",
        "GR",
        "HU",
        "IS",
        "IT",
        "LV",
        "LT",
        "LU",
        "ME",
        "NL",
        "MK",
        "NO",
        "PL",
        "PT",
        "RO",
        "SK",
        "SI",
        "ES",
        "SE",
        "TR",
        "GB",
        "US",
    ),
    # All European countries
    "EUROPE": tuple(c.iso2 for c in COUNTRIES if c.continent == "EUROPE"),
    # Convenience single-country & regional shortcuts
    "US": ("US",),
    "USA": ("US",),
    "POLAND": ("PL",),
    "NORTH_AMERICA": tuple(c.iso2 for c in COUNTRIES if c.continent == "NORTH_AMERICA"),
    "SOUTH_AMERICA": tuple(c.iso2 for c in COUNTRIES if c.continent == "SOUTH_AMERICA"),
    "AMERICAS": tuple(
        c.iso2 for c in COUNTRIES if c.continent in {"NORTH_AMERICA", "SOUTH_AMERICA"}
    ),
    "LATAM": tuple(
        c.iso2
        for c in COUNTRIES
        if c.continent == "SOUTH_AMERICA"
        or c.iso2 in {"MX", "CU", "DO", "GT", "HN", "CR", "PA", "SV", "NI", "HT"}
    ),
    "ASIA": tuple(c.iso2 for c in COUNTRIES if c.continent == "ASIA"),
    "MIDDLE_EAST": tuple(c.iso2 for c in COUNTRIES if c.continent == "MIDDLE_EAST"),
    "AFRICA": tuple(c.iso2 for c in COUNTRIES if c.continent == "AFRICA"),
    "OCEANIA": tuple(c.iso2 for c in COUNTRIES if c.continent == "OCEANIA"),
    "INDO_PACIFIC": (
        "AU",
        "NZ",
        "JP",
        "KR",
        "TW",
        "IN",
        "ID",
        "PH",
        "SG",
        "TH",
        "VN",
        "MY",
        "US",
    ),
    "G7": ("CA", "FR", "DE", "IT", "JP", "GB", "US"),
    "G20": (
        "AR",
        "AU",
        "BR",
        "CA",
        "CN",
        "FR",
        "DE",
        "IN",
        "ID",
        "IT",
        "JP",
        "MX",
        "RU",
        "SA",
        "ZA",
        "KR",
        "TR",
        "GB",
        "US",
    ),
    "NORDICS": ("DK", "FI", "IS", "NO", "SE"),
    "BALTICS": ("EE", "LV", "LT"),
    "VISEGRAD": ("CZ", "HU", "PL", "SK"),
}

# Supranational / bloc Wikidata organization QIDs linked to each scope
SCOPE_ORGANIZATIONS: dict[str, tuple[str, ...]] = {
    "EU": (
        "Q458",  # European Union
        "Q8880",  # European Commission
        "Q8889",  # European Parliament
        "Q8896",  # European Council
    ),
    "NATO": (
        "Q7184",  # NATO
    ),
    "EUROPE": (
        "Q8908",  # Council of Europe
        "Q81299",  # OSCE
    ),
    "US": (
        "Q11268",  # United States Congress
        "Q35525",  # White House
    ),
    "G7": ("Q1764511",),
    "G20": ("Q19771",),
    "WORLD": ("Q1065",),  # United Nations
}


def resolve_country(code_or_qid: str) -> CountryInfo | None:
    """Resolve an ISO-2, ISO-3, FIPS, Wikidata QID, or English country name."""
    token = code_or_qid.strip()
    if not token:
        return None
    upper = token.upper()
    if upper in COUNTRY_BY_ISO2:
        return COUNTRY_BY_ISO2[upper]
    if upper in COUNTRY_BY_ISO3:
        return COUNTRY_BY_ISO3[upper]
    if upper in COUNTRY_BY_QID:
        return COUNTRY_BY_QID[upper]
    if upper in HISTORICAL_COUNTRY_QIDS:
        return COUNTRY_BY_ISO2.get(HISTORICAL_COUNTRY_QIDS[upper])
    if token.lower() in COUNTRY_BY_NAME_LOWER:
        return COUNTRY_BY_NAME_LOWER[token.lower()]
    return None


def resolve_country_by_fips(fips_code: str | None) -> CountryInfo | None:
    """Resolve a 2-char GDELT FIPS-10-4 country code to canonical CountryInfo."""
    if not fips_code:
        return None
    return COUNTRY_BY_FIPS.get(fips_code.strip().upper())
