"""Loader & CockroachDB sync for static YAML reference datasets in `pipelines/data/`.

All static reference data (curated media outlets, geopolitical scopes, link weight
policies, golden quality links, NER filters, and publisher metadata) lives cleanly
as versioned YAML under `pipelines/data/`.

During pipeline loading (`sync_reference_data_to_db`), YAML entries are upserted into
CockroachDB tables (`media_outlet`, `geo_scope`, `weight_policy`). Any row edited via
the backend API has `human_verified = True` and is NEVER overwritten by subsequent
YAML syncs, so database edits remain the live source of truth.
"""

from __future__ import annotations

import os
from datetime import UTC, datetime
from functools import lru_cache
from pathlib import Path
from typing import Any

import yaml
from sqlalchemy.exc import OperationalError, ProgrammingError
from sqlmodel.ext.asyncio.session import AsyncSession

from caatch_pipelines.db_models import (
    GeoScopeConfig,
    MediaOutlet,
    PoliticalLeaning,
    ReliabilityTier,
    WeightPolicyConfig,
    create_pipeline_engine,
    create_pipeline_session_factory,
)


def _resolve_data_dir() -> Path:
    env_dir = os.getenv("CAATCH_REFERENCE_DATA_DIR", "").strip()
    if env_dir:
        candidate = Path(env_dir)
        if candidate.is_dir():
            return candidate
    for candidate in (
        Path(__file__).resolve().parent.parent / "data",
        Path("/app/data"),
        Path.cwd() / "data",
    ):
        if (candidate / "media_outlets.yaml").is_file():
            return candidate
    return Path(__file__).resolve().parent.parent / "data"


DATA_DIR: Path = _resolve_data_dir()


@lru_cache(maxsize=16)
def _load_yaml_file(filename: str) -> dict[str, Any]:
    path = DATA_DIR / filename
    with path.open("r", encoding="utf-8") as fh:
        loaded = yaml.safe_load(fh)
    return loaded if isinstance(loaded, dict) else {}


def load_media_outlets_yaml() -> list[dict[str, Any]]:
    raw = _load_yaml_file("media_outlets.yaml").get("outlets")
    return list(raw) if isinstance(raw, list) else []


def load_geo_scopes_yaml() -> list[dict[str, Any]]:
    raw = _load_yaml_file("geo_scopes.yaml").get("scopes")
    return list(raw) if isinstance(raw, list) else []


def load_geo_scopes_map() -> dict[str, tuple[str, ...]]:
    out: dict[str, tuple[str, ...]] = {}
    for entry in load_geo_scopes_yaml():
        key = str(entry.get("scope_key") or "").strip().upper()
        codes = [
            str(c).strip().upper()
            for c in (entry.get("countries") or [])
            if str(c).strip()
        ]
        if key:
            out[key] = tuple(codes)
    return out


def load_weight_policies_yaml() -> tuple[dict[str, Any], list[dict[str, Any]]]:
    doc = _load_yaml_file("weight_policies.yaml")
    default_pol = doc.get("default_policy")
    policies = doc.get("policies")
    return (
        dict(default_pol) if isinstance(default_pol, dict) else {},
        list(policies) if isinstance(policies, list) else [],
    )


def load_golden_links_yaml() -> list[dict[str, Any]]:
    raw = _load_yaml_file("golden_links.yaml").get("golden_links")
    return list(raw) if isinstance(raw, list) else []


def load_entity_filters_yaml() -> dict[str, Any]:
    return dict(_load_yaml_file("entity_filters.yaml"))


def load_publishers_yaml() -> dict[str, Any]:
    return dict(_load_yaml_file("publishers.yaml"))


async def sync_reference_data_to_db(session: AsyncSession) -> dict[str, int]:
    """Load `geo_scopes.yaml`, `weight_policies.yaml`, and `media_outlets.yaml` into DB.

    Strictly preserves any row marked `human_verified = True` (edited via backend API).
    """
    now = datetime.now(UTC).replace(tzinfo=None)
    stats = {
        "geo_scopes_inserted": 0,
        "geo_scopes_updated": 0,
        "geo_scopes_preserved": 0,
        "weight_policies_inserted": 0,
        "weight_policies_updated": 0,
        "weight_policies_preserved": 0,
        "media_outlets_inserted": 0,
        "media_outlets_updated": 0,
        "media_outlets_preserved": 0,
    }

    # 1. Geo scopes
    for entry in load_geo_scopes_yaml():
        key = str(entry.get("scope_key") or "").strip().upper()
        if not key:
            continue
        label = str(entry.get("label") or key)
        csv_codes = ",".join(
            sorted(
                {
                    str(c).strip().upper()
                    for c in (entry.get("countries") or [])
                    if str(c).strip()
                }
            )
        )
        existing = await session.get(GeoScopeConfig, key)
        if existing is None:
            session.add(
                GeoScopeConfig(
                    scope_key=key,
                    label=label,
                    country_codes_csv=csv_codes,
                    human_verified=False,
                    updated_at=now,
                )
            )
            stats["geo_scopes_inserted"] += 1
        elif existing.human_verified:
            stats["geo_scopes_preserved"] += 1
        elif existing.label != label or existing.country_codes_csv != csv_codes:
            existing.label = label
            existing.country_codes_csv = csv_codes
            existing.updated_at = now
            session.add(existing)
            stats["geo_scopes_updated"] += 1

    # 2. Weight policies
    _default_pol, policies = load_weight_policies_yaml()
    for pol in policies:
        pkey = str(pol.get("policy_key") or "").strip()
        if not pkey:
            continue
        existing_wp = await session.get(WeightPolicyConfig, pkey)
        if existing_wp is None:
            session.add(
                WeightPolicyConfig(
                    policy_key=pkey,
                    source_type=str(pol["source_type"]),
                    label=str(pol["label"]),
                    target_type=str(pol["target_type"]),
                    base_weight=float(pol["base_weight"]),
                    decay_scale_hours=float(pol["decay_scale_hours"]),
                    secondary_scale_hours=(
                        float(pol["secondary_scale_hours"])
                        if pol.get("secondary_scale_hours") is not None
                        else None
                    ),
                    fast_weight=float(pol.get("fast_weight", 1.0)),
                    decay_shift=float(pol.get("decay_shift", 2.0)),
                    min_freshness=float(pol.get("min_freshness", 0.05)),
                    unknown_freshness=float(pol.get("unknown_freshness", 0.10)),
                    ongoing_freshness=(
                        float(pol["ongoing_freshness"])
                        if pol.get("ongoing_freshness") is not None
                        else None
                    ),
                    human_verified=False,
                    updated_at=now,
                )
            )
            stats["weight_policies_inserted"] += 1
        elif existing_wp.human_verified:
            stats["weight_policies_preserved"] += 1
        else:
            existing_wp.base_weight = float(pol["base_weight"])
            existing_wp.decay_scale_hours = float(pol["decay_scale_hours"])
            existing_wp.secondary_scale_hours = (
                float(pol["secondary_scale_hours"])
                if pol.get("secondary_scale_hours") is not None
                else None
            )
            existing_wp.fast_weight = float(pol.get("fast_weight", 1.0))
            existing_wp.decay_shift = float(pol.get("decay_shift", 2.0))
            existing_wp.min_freshness = float(pol.get("min_freshness", 0.05))
            existing_wp.unknown_freshness = float(pol.get("unknown_freshness", 0.10))
            existing_wp.ongoing_freshness = (
                float(pol["ongoing_freshness"])
                if pol.get("ongoing_freshness") is not None
                else None
            )
            existing_wp.updated_at = now
            session.add(existing_wp)
            stats["weight_policies_updated"] += 1

    # 3. Media outlets
    for item in load_media_outlets_yaml():
        domain = str(item.get("domain") or "").strip().lower()
        if not domain:
            continue
        aliases_csv = ",".join(str(a) for a in (item.get("aliases") or [])) or None
        leaning = PoliticalLeaning(str(item.get("political_leaning") or "unknown"))
        tier = ReliabilityTier(str(item.get("reliability_tier") or "unrated"))
        is_visible = tier != ReliabilityTier.UNRATED
        is_filtered = not is_visible
        existing_mo = await session.get(MediaOutlet, domain)
        if existing_mo is None:
            session.add(
                MediaOutlet(
                    domain=domain,
                    name=str(item.get("name") or domain),
                    aliases_csv=aliases_csv,
                    country_code=item.get("country_code"),
                    political_leaning=leaning,
                    leaning_score=float(item.get("leaning_score", 0.0)),
                    reliability_tier=tier,
                    reliability_score=float(item.get("reliability_score", 0.5)),
                    is_state_media=bool(item.get("is_state_media", False)),
                    is_visible=is_visible,
                    is_filtered_out=is_filtered,
                    human_verified=False,
                    updated_at=now,
                )
            )
            stats["media_outlets_inserted"] += 1
        elif existing_mo.human_verified:
            stats["media_outlets_preserved"] += 1
        else:
            existing_mo.name = str(item.get("name") or domain)
            existing_mo.aliases_csv = aliases_csv
            existing_mo.country_code = item.get("country_code")
            existing_mo.political_leaning = leaning
            existing_mo.leaning_score = float(item.get("leaning_score", 0.0))
            existing_mo.reliability_tier = tier
            existing_mo.reliability_score = float(item.get("reliability_score", 0.5))
            existing_mo.is_state_media = bool(item.get("is_state_media", False))
            existing_mo.is_visible = is_visible
            existing_mo.is_filtered_out = is_filtered
            existing_mo.updated_at = now
            session.add(existing_mo)
            stats["media_outlets_updated"] += 1

    await session.commit()
    return stats


async def sync_reference_data_for_url(
    database_url: str,
    *,
    ignore_missing_tables: bool = True,
) -> dict[str, int] | None:
    """Open a short-lived DB session and sync `pipelines/data/*.yaml` into DB tables."""
    engine = create_pipeline_engine(database_url)
    try:
        async with create_pipeline_session_factory(engine)() as session:
            return await sync_reference_data_to_db(session)
    except (OperationalError, ProgrammingError):
        if ignore_missing_tables:
            return None
        raise
    finally:
        await engine.dispose()
