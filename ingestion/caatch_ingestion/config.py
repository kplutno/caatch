"""Configuration models for the Caatch ingestion pipeline."""

from pathlib import Path

import yaml
from pydantic import BaseModel, Field

from caatch_ingestion.extraction.models import ExtractionConfig
from caatch_ingestion.filters import IngestionFilterConfig


class SparqlDiscoveryConfig(BaseModel):
    enabled: bool = False
    start_year: int | None = 1900
    end_year: int | None = 2000
    limit: int = Field(default=25, ge=1, le=20000)
    require_participants: bool = True
    event_classes: list[str] = Field(
        default_factory=lambda: ["Q131569", "Q1072326", "Q2020153"]
    )


class GdeltSourceConfig(BaseModel):
    """Configuration for GDELT 2.0 15-minute live global news events + GKG."""

    enabled: bool = False
    lookback_hours: float = Field(default=6.0, gt=0.0, le=168.0)
    max_slices: int = Field(default=16, ge=1, le=200)
    max_events: int = Field(default=500, ge=1, le=10000)
    min_mentions: int = Field(default=2, ge=1)
    europe_min_mentions: int | None = Field(default=None, ge=1)
    max_us_share: float | None = Field(default=None, ge=0.0, le=1.0)
    include_translation: bool = False
    include_gkg_entities: bool = True
    max_people_per_event: int = Field(default=5, ge=0, le=20)
    max_orgs_per_event: int = Field(default=3, ge=0, le=20)


class PublicationEngineConfig(BaseModel):
    """Configuration for the Publication Engine (RSS/Atom feeds & article extraction)."""

    enabled: bool = True
    rss_feeds: list[str] = Field(default_factory=list)
    max_items_per_feed: int = Field(default=30, ge=1, le=200)


class SejmSourceConfig(BaseModel):
    """Configuration for the official Sejm RP Open Data API (Polish Parliament)."""

    enabled: bool = False
    term: int = Field(default=10, ge=1, le=30)
    max_proceedings: int = Field(default=12, ge=1, le=100)


class FetchConfig(BaseModel):
    max_neighbor_entities: int = Field(default=250, ge=0, le=50000)
    hydrate_person_memberships: bool = True
    enrich_wikipedia: bool = True
    language: str = "en"
    wikidata_batch_size: int = Field(default=50, ge=1, le=50)
    wikidata_concurrency: int = Field(default=4, ge=1, le=8)
    request_delay_seconds: float = Field(default=0.1, ge=0.0)
    timeout_seconds: float = Field(default=45.0, gt=0.0)
    user_agent: str = (
        "CaatchIngestionBot/0.1 (https://github.com/caatch; contact@caatch.local)"
    )


class SeedConfig(BaseModel):
    name: str = "historical-politics"
    description: str = ""
    filter: IngestionFilterConfig = Field(default_factory=IngestionFilterConfig)
    seed_events: list[str] = Field(default_factory=list)
    seed_persons: list[str] = Field(default_factory=list)
    seed_organizations: list[str] = Field(default_factory=list)
    seed_places: list[str] = Field(default_factory=list)
    sparql_discovery: SparqlDiscoveryConfig = Field(
        default_factory=SparqlDiscoveryConfig
    )
    gdelt: GdeltSourceConfig = Field(default_factory=GdeltSourceConfig)
    publications: PublicationEngineConfig = Field(
        default_factory=PublicationEngineConfig
    )
    sejm: SejmSourceConfig = Field(default_factory=SejmSourceConfig)
    extraction: ExtractionConfig = Field(default_factory=ExtractionConfig)
    fetch: FetchConfig = Field(default_factory=FetchConfig)

    @classmethod
    def from_yaml(cls, path: Path) -> "SeedConfig":
        raw = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
        return cls.model_validate(raw)
