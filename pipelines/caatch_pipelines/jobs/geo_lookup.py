"""Geopolitical scope resolver backed by `pipelines/data/geo_scopes.yaml` and DB `geo_scope`."""

from __future__ import annotations

from sqlmodel import select
from sqlmodel.ext.asyncio.session import AsyncSession

from caatch_pipelines.db_models import GeoScopeConfig
from caatch_pipelines.reference_data import load_geo_scopes_map

GEO_SCOPES: dict[str, tuple[str, ...]] = load_geo_scopes_map()


def resolve_country_codes(
    *,
    scope: str | None = None,
    country: str | None = None,
    scopes_map: dict[str, tuple[str, ...]] | None = None,
) -> list[str] | None:
    """Resolve comma-separated scope and/or country params into sorted ISO-2 codes."""
    lookup = scopes_map if scopes_map is not None else GEO_SCOPES
    codes: set[str] = set()
    if scope:
        tokens = [t.strip().upper() for t in scope.split(",") if t.strip()]
        if "WORLD" in tokens:
            return None
        for token in tokens:
            if token in lookup:
                codes.update(lookup[token])
            elif len(token) == 2 and token.isalpha():
                codes.add(token)
    if country:
        for token in country.split(","):
            code = token.strip().upper()
            if code:
                codes.add(code)
    return sorted(codes) if codes else None


async def load_effective_geo_scopes(
    session: AsyncSession,
) -> dict[str, tuple[str, ...]]:
    """Load DB-editable `geo_scope` rows merged on top of YAML defaults."""
    merged = dict(load_geo_scopes_map())
    rows = (await session.exec(select(GeoScopeConfig))).all()
    for row in rows:
        key = row.scope_key.strip().upper()
        codes = tuple(
            c.strip().upper()
            for c in (row.country_codes_csv or "").split(",")
            if c.strip()
        )
        if key:
            merged[key] = codes
    return merged
