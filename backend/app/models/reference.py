"""Database-backed reference configuration tables (seeded from `pipelines/data/*.yaml`).

Static defaults live as YAML inside `pipelines/data/` and are loaded into CockroachDB
by the batch pipelines. Moderators and admins can override any scope or weight policy
live in CockroachDB (`human_verified = True`), and subsequent pipeline loads preserve
those database overrides automatically.
"""

from datetime import UTC, datetime

from pydantic import BaseModel, NaiveDatetime
from sqlmodel import AutoString, Column, Field, SQLModel


def _utc_now_naive() -> datetime:
    return datetime.now(UTC).replace(tzinfo=None)


class GeoScopeConfig(SQLModel, table=True):
    """Editable geopolitical scope -> ISO-2 country list stored in CockroachDB."""

    __tablename__ = "geo_scope"

    scope_key: str = Field(sa_column=Column(AutoString(32), primary_key=True))
    label: str = Field(sa_type=AutoString(80))
    country_codes_csv: str = Field(default="", sa_type=AutoString)
    human_verified: bool = Field(default=False)
    updated_at: NaiveDatetime = Field(default_factory=_utc_now_naive)


class GeoScopeUpsert(BaseModel):
    scope_key: str
    label: str
    countries: list[str]


class WeightPolicyConfig(SQLModel, table=True):
    """Editable per-(source_type, label, target_type) link weighting policy stored in DB."""

    __tablename__ = "weight_policy"

    policy_key: str = Field(sa_column=Column(AutoString(64), primary_key=True))
    source_type: str = Field(sa_type=AutoString(24))
    label: str = Field(sa_type=AutoString(32))
    target_type: str = Field(sa_type=AutoString(24))
    base_weight: float = Field(default=1.0)
    decay_scale_hours: float = Field(default=720.0)
    secondary_scale_hours: float | None = Field(default=None, nullable=True)
    fast_weight: float = Field(default=1.0)
    decay_shift: float = Field(default=2.0)
    min_freshness: float = Field(default=0.05)
    unknown_freshness: float = Field(default=0.10)
    ongoing_freshness: float | None = Field(default=None, nullable=True)
    human_verified: bool = Field(default=False)
    updated_at: NaiveDatetime = Field(default_factory=_utc_now_naive)


class WeightPolicyUpsert(BaseModel):
    source_type: str
    label: str
    target_type: str
    base_weight: float
    decay_scale_hours: float
    secondary_scale_hours: float | None = None
    fast_weight: float = 1.0
    decay_shift: float = 2.0
    min_freshness: float = 0.05
    unknown_freshness: float = 0.10
    ongoing_freshness: float | None = None
