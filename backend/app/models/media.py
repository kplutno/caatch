"""Media outlet reliability, political leaning, and explicit UI visibility models."""

from datetime import UTC, datetime
from enum import StrEnum

from pydantic import NaiveDatetime
from sqlalchemy import Index
from sqlmodel import AutoString, Field, SQLModel


class PoliticalLeaning(StrEnum):
    LEFT = "left"
    CENTER_LEFT = "center_left"
    CENTER = "center"
    CENTER_RIGHT = "center_right"
    RIGHT = "right"
    UNKNOWN = "unknown"


class ReliabilityTier(StrEnum):
    HIGH = "high"
    MEDIUM = "medium"
    LOW = "low"
    UNRATED = "unrated"


class MediaOutletBase(SQLModel):
    model_config = {"use_enum_values": True}

    name: str
    aliases_csv: str | None = Field(default=None, nullable=True)
    country_code: str | None = Field(default=None, nullable=True, max_length=8)
    political_leaning: PoliticalLeaning = Field(
        default=PoliticalLeaning.UNKNOWN, sa_type=AutoString, index=True
    )
    leaning_score: float = Field(
        default=0.0,
        description="Continuous spectrum score: -1.0 (left) to 0.0 (center) to +1.0 (right)",
    )
    reliability_tier: ReliabilityTier = Field(
        default=ReliabilityTier.UNRATED, sa_type=AutoString, index=True
    )
    reliability_score: float = Field(
        default=0.5,
        ge=0.0,
        le=1.0,
        description="Factual reliability score in [0.0, 1.0]",
    )
    is_state_media: bool = Field(default=False)
    is_visible: bool = Field(default=True, index=True)
    is_filtered_out: bool = Field(default=False, index=True)
    publication_count: int = Field(default=0)
    human_verified: bool = Field(default=False)
    notes: str | None = Field(default=None, nullable=True)


class MediaOutlet(MediaOutletBase, table=True):
    """Canonical news publisher/domain metadata used by publication & weighting pipelines."""

    __tablename__ = "media_outlet"
    __table_args__ = (
        Index(
            "ix_media_outlet_visible_rank",
            "is_visible",
            "publication_count",
            "reliability_score",
            "domain",
        ),
    )

    domain: str = Field(primary_key=True, max_length=160)
    updated_at: NaiveDatetime = Field(
        default_factory=lambda: datetime.now(UTC).replace(tzinfo=None)
    )


class MediaOutletUpsert(MediaOutletBase):
    domain: str
    is_visible: bool | None = None  # type: ignore[assignment]
