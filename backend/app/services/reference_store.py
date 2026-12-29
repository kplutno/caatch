"""Thin async DB store for YAML-seeded reference tables (`geo_scope`, `weight_policy`).

All static reference defaults live in `pipelines/data/*.yaml` and are loaded into
CockroachDB by `caatch-pipelines`. The backend API reads directly from CockroachDB
and allows admins/moderators to edit scopes and weight policies live in the database
(setting `human_verified = True` so pipeline reloads preserve DB edits).
"""

from datetime import UTC, datetime
from typing import Any
from urllib.parse import urlparse

from sqlmodel import col, select
from sqlmodel.ext.asyncio.session import AsyncSession

from app.models.reference import (
    GeoScopeConfig,
    GeoScopeUpsert,
    WeightPolicyConfig,
    WeightPolicyUpsert,
)


def extract_domain(url_or_host: str | None) -> str | None:
    """Extract normalized lowercase root host (stripping leading `www.`) from a URL or domain."""
    if not url_or_host:
        return None
    raw = url_or_host.strip()
    if not raw:
        return None
    candidate = raw if "://" in raw else f"https://{raw}"
    try:
        host = (urlparse(candidate).netloc or "").lower().strip()
    except ValueError:
        return None
    if ":" in host:
        host = host.split(":", 1)[0]
    host = host.removeprefix("www.")
    return host or None


async def resolve_country_codes_from_db(
    session: AsyncSession,
    *,
    scope: str | None = None,
    country: str | None = None,
) -> list[str] | None:
    """Resolve scope / country query params into ISO-2 codes using CockroachDB `geo_scope`."""
    codes: set[str] = set()
    if scope:
        tokens = [t.strip().upper() for t in scope.split(",") if t.strip()]
        if "WORLD" in tokens:
            return None
        scope_map: dict[str, list[str]] = {}
        if tokens:
            rows = (
                await session.exec(
                    select(GeoScopeConfig).where(
                        col(GeoScopeConfig.scope_key).in_(tokens)
                    )
                )
            ).all()
            for r in rows:
                scope_map[r.scope_key.upper()] = [
                    c.strip().upper()
                    for c in (r.country_codes_csv or "").split(",")
                    if c.strip()
                ]
        for token in tokens:
            if token in scope_map:
                codes.update(scope_map[token])
            elif token == "POLAND":
                codes.add("PL")
            elif token in {"US", "USA"}:
                codes.add("US")
            elif len(token) == 2 and token.isalpha():
                codes.add(token)

    if country:
        for token in country.split(","):
            code = token.strip().upper()
            if code:
                codes.add(code)

    return sorted(codes) if codes else None


async def list_geo_scopes_from_db(session: AsyncSession) -> list[dict[str, Any]]:
    rows = (
        await session.exec(
            select(GeoScopeConfig).order_by(col(GeoScopeConfig.scope_key).asc())
        )
    ).all()
    return [
        {
            "scope_key": r.scope_key,
            "label": r.label,
            "countries": [
                c.strip().upper()
                for c in (r.country_codes_csv or "").split(",")
                if c.strip()
            ],
            "human_verified": r.human_verified,
            "updated_at": r.updated_at.isoformat(),
        }
        for r in rows
    ]


async def upsert_geo_scope_in_db(
    session: AsyncSession, payload: GeoScopeUpsert
) -> dict[str, Any]:
    key = payload.scope_key.strip().upper()
    clean_codes = sorted({c.strip().upper() for c in payload.countries if c.strip()})
    csv_codes = ",".join(clean_codes)
    now = datetime.now(UTC).replace(tzinfo=None)
    existing = await session.get(GeoScopeConfig, key)
    if existing is None:
        row = GeoScopeConfig(
            scope_key=key,
            label=payload.label.strip() or key,
            country_codes_csv=csv_codes,
            human_verified=True,
            updated_at=now,
        )
    else:
        row = existing
        row.label = payload.label.strip() or key
        row.country_codes_csv = csv_codes
        row.human_verified = True
        row.updated_at = now
    session.add(row)
    await session.commit()
    await session.refresh(row)
    return {
        "scope_key": row.scope_key,
        "label": row.label,
        "countries": clean_codes,
        "human_verified": row.human_verified,
        "updated_at": row.updated_at.isoformat(),
    }


async def list_weight_policies_from_db(session: AsyncSession) -> list[dict[str, Any]]:
    rows = (
        await session.exec(
            select(WeightPolicyConfig).order_by(
                col(WeightPolicyConfig.policy_key).asc()
            )
        )
    ).all()
    return [
        {
            "policy_key": r.policy_key,
            "source_type": r.source_type,
            "label": r.label,
            "target_type": r.target_type,
            "base_weight": r.base_weight,
            "decay_scale_hours": r.decay_scale_hours,
            "secondary_scale_hours": r.secondary_scale_hours,
            "fast_weight": r.fast_weight,
            "decay_shift": r.decay_shift,
            "min_freshness": r.min_freshness,
            "unknown_freshness": r.unknown_freshness,
            "ongoing_freshness": r.ongoing_freshness,
            "human_verified": r.human_verified,
            "updated_at": r.updated_at.isoformat(),
        }
        for r in rows
    ]


async def upsert_weight_policy_in_db(
    session: AsyncSession, payload: WeightPolicyUpsert
) -> dict[str, Any]:
    pkey = f"{payload.source_type}:{payload.label}:{payload.target_type}"
    now = datetime.now(UTC).replace(tzinfo=None)
    existing = await session.get(WeightPolicyConfig, pkey)
    if existing is None:
        row = WeightPolicyConfig(
            policy_key=pkey,
            source_type=payload.source_type,
            label=payload.label,
            target_type=payload.target_type,
            base_weight=payload.base_weight,
            decay_scale_hours=payload.decay_scale_hours,
            secondary_scale_hours=payload.secondary_scale_hours,
            fast_weight=payload.fast_weight,
            decay_shift=payload.decay_shift,
            min_freshness=payload.min_freshness,
            unknown_freshness=payload.unknown_freshness,
            ongoing_freshness=payload.ongoing_freshness,
            human_verified=True,
            updated_at=now,
        )
    else:
        row = existing
        row.base_weight = payload.base_weight
        row.decay_scale_hours = payload.decay_scale_hours
        row.secondary_scale_hours = payload.secondary_scale_hours
        row.fast_weight = payload.fast_weight
        row.decay_shift = payload.decay_shift
        row.min_freshness = payload.min_freshness
        row.unknown_freshness = payload.unknown_freshness
        row.ongoing_freshness = payload.ongoing_freshness
        row.human_verified = True
        row.updated_at = now
    session.add(row)
    await session.commit()
    await session.refresh(row)
    return {
        "policy_key": row.policy_key,
        "source_type": row.source_type,
        "label": row.label,
        "target_type": row.target_type,
        "base_weight": row.base_weight,
        "decay_scale_hours": row.decay_scale_hours,
        "secondary_scale_hours": row.secondary_scale_hours,
        "fast_weight": row.fast_weight,
        "decay_shift": row.decay_shift,
        "min_freshness": row.min_freshness,
        "unknown_freshness": row.unknown_freshness,
        "ongoing_freshness": row.ongoing_freshness,
        "human_verified": row.human_verified,
        "updated_at": row.updated_at.isoformat(),
    }
