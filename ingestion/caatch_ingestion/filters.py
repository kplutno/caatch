"""Composable, extensible world-capable filter engine for multi-source ingestion."""

import hashlib
import json
from dataclasses import dataclass

from pydantic import BaseModel, Field

from caatch_ingestion.geo import (
    BUILTIN_SCOPES,
    COUNTRY_BY_ISO2,
    SCOPE_ORGANIZATIONS,
    CountryInfo,
    resolve_country,
    resolve_country_by_fips,
)


class IngestionFilterConfig(BaseModel):
    """Declarative filter controlling what parts of the world/time window to ingest.

    Leave `scopes` empty (or set `scopes: ["WORLD"]`) and `countries: []` for unrestricted
    global ingestion. Combine any built-in scopes (`EU`, `NATO`, `US`, `EUROPE`, `ASIA`,
    `AFRICA`, `AMERICAS`, `G7`, `G20`, ...), explicit country codes, or `custom_scopes`.
    """

    scopes: list[str] = Field(default_factory=list)
    countries: list[str] = Field(default_factory=list)
    exclude_countries: list[str] = Field(default_factory=list)
    regions: list[str] = Field(default_factory=list)
    cities: list[str] = Field(default_factory=list)
    organizations: list[str] = Field(default_factory=list)
    start_year: int | None = None
    end_year: int | None = None
    custom_scopes: dict[str, list[str]] = Field(default_factory=dict)

    def resolve(self) -> "ResolvedFilter":
        """Expand scopes, custom scopes, and country aliases into source-ready sets."""
        normalized_scopes = [s.strip().upper() for s in self.scopes if s.strip()]
        normalized_custom = {
            k.strip().upper(): [c.strip().upper() for c in v if c.strip()]
            for k, v in self.custom_scopes.items()
        }

        is_worldwide = "WORLD" in normalized_scopes or (
            not normalized_scopes and not self.countries and not self.organizations
        )

        included_iso2: set[str] = set()
        org_qids: set[str] = {
            q.strip().upper() for q in self.organizations if q.strip()
        }

        if not is_worldwide:
            for scope in normalized_scopes:
                if scope in normalized_custom:
                    for raw_code in normalized_custom[scope]:
                        info = resolve_country(raw_code)
                        if info:
                            included_iso2.add(info.iso2)
                elif scope in BUILTIN_SCOPES:
                    included_iso2.update(BUILTIN_SCOPES[scope])
                else:
                    # Allow passing a country code/name directly as a scope
                    info = resolve_country(scope)
                    if info:
                        included_iso2.add(info.iso2)
                    else:
                        known = ", ".join(sorted(BUILTIN_SCOPES.keys()))
                        raise ValueError(
                            f"Unknown scope {scope!r}. Built-in scopes: WORLD, {known} "
                            "(or define it under filter.custom_scopes)."
                        )

                if scope in SCOPE_ORGANIZATIONS:
                    org_qids.update(SCOPE_ORGANIZATIONS[scope])

            for raw_code in self.countries:
                info = resolve_country(raw_code)
                if info is None:
                    raise ValueError(f"Unknown country code/name: {raw_code!r}")
                included_iso2.add(info.iso2)

        excluded_iso2: set[str] = set()
        for raw_code in self.exclude_countries:
            info = resolve_country(raw_code)
            if info:
                excluded_iso2.add(info.iso2)

        if is_worldwide and excluded_iso2:
            included_iso2 = {c for c in COUNTRY_BY_ISO2 if c not in excluded_iso2}
            is_worldwide = False
        else:
            included_iso2 -= excluded_iso2

        resolved_countries: tuple[CountryInfo, ...] = tuple(
            COUNTRY_BY_ISO2[code]
            for code in sorted(included_iso2)
            if code in COUNTRY_BY_ISO2
        )

        return ResolvedFilter(
            is_worldwide=is_worldwide,
            scopes=tuple(dict.fromkeys(normalized_scopes)),
            countries=resolved_countries,
            country_iso2=frozenset(c.iso2 for c in resolved_countries),
            country_iso3=frozenset(c.iso3 for c in resolved_countries),
            country_fips=frozenset(c.fips for c in resolved_countries),
            country_qids=frozenset(c.wikidata_qid for c in resolved_countries),
            excluded_iso2=frozenset(excluded_iso2),
            organization_qids=frozenset(org_qids),
            regions=frozenset(r.strip().lower() for r in self.regions if r.strip()),
            cities=frozenset(c.strip().lower() for c in self.cities if c.strip()),
            start_year=self.start_year,
            end_year=self.end_year,
        )


@dataclass(frozen=True)
class ResolvedFilter:
    """Compiled, source-agnostic geographic and temporal filter."""

    is_worldwide: bool
    scopes: tuple[str, ...]
    countries: tuple[CountryInfo, ...]
    country_iso2: frozenset[str]
    country_iso3: frozenset[str]
    country_fips: frozenset[str]
    country_qids: frozenset[str]
    excluded_iso2: frozenset[str]
    organization_qids: frozenset[str]
    regions: frozenset[str]
    cities: frozenset[str]
    start_year: int | None
    end_year: int | None

    def matches_country(
        self,
        *,
        iso2: str | None = None,
        iso3: str | None = None,
        fips: str | None = None,
        wikidata_qid: str | None = None,
    ) -> bool:
        """Return True if the provided country identifier passes this filter."""
        if self.is_worldwide:
            return not (iso2 and iso2.upper() in self.excluded_iso2)

        if iso2 and iso2.strip().upper() in self.country_iso2:
            return True
        if iso3 and iso3.strip().upper() in self.country_iso3:
            return True
        if fips and fips.strip().upper() in self.country_fips:
            return True
        if wikidata_qid and wikidata_qid.strip().upper() in self.country_qids:
            return True

        # Fallback: resolve FIPS/ISO3 to ISO2 in case of alias
        if fips:
            info = resolve_country_by_fips(fips)
            if info and info.iso2 in self.country_iso2:
                return True
        return False

    def matches_location(
        self,
        *,
        country_code: str | None = None,
        region: str | None = None,
        city: str | None = None,
    ) -> bool:
        """Return True if a (country, region, city) tuple matches all active filters."""
        if not self.is_worldwide:
            if not country_code or country_code.upper() not in self.country_iso2:
                return False
        elif country_code and country_code.upper() in self.excluded_iso2:
            return False

        if self.regions and (
            not region or not any(r in region.lower() for r in self.regions)
        ):
            return False
        return not (
            self.cities
            and (not city or not any(c in city.lower() for c in self.cities))
        )

    def fingerprint(self) -> str:
        """Stable short hash of this filter so each slice maintains its own watermark."""
        payload = {
            "world": self.is_worldwide,
            "countries": sorted(self.country_iso2),
            "excluded": sorted(self.excluded_iso2),
            "orgs": sorted(self.organization_qids),
            "regions": sorted(self.regions),
            "cities": sorted(self.cities),
            "start_year": self.start_year,
            "end_year": self.end_year,
        }
        digest = hashlib.sha256(
            json.dumps(payload, sort_keys=True).encode("utf-8")
        ).hexdigest()
        return digest[:12]

    def summary(self) -> str:
        """Human-readable summary for CLI output and raw snapshot metadata."""
        geo_part = (
            "WORLD"
            if self.is_worldwide
            else f"{'+'.join(self.scopes) or 'CUSTOM'} ({len(self.country_iso2)} countries)"
        )
        extras: list[str] = [geo_part]
        if self.organization_qids:
            extras.append(f"{len(self.organization_qids)} orgs")
        if self.cities:
            extras.append(f"cities={','.join(sorted(self.cities))}")
        if self.regions:
            extras.append(f"regions={','.join(sorted(self.regions))}")
        if self.start_year or self.end_year:
            extras.append(f"years={self.start_year or '*'}..{self.end_year or '*'}")
        return " | ".join(extras)
