"""Configuration models for the Caatch ingestion pipeline."""

from pathlib import Path

import yaml
from pydantic import BaseModel, Field


class SparqlDiscoveryConfig(BaseModel):
    enabled: bool = False
    start_year: int = 1900
    end_year: int = 2000
    limit: int = Field(default=25, ge=1, le=500)
    event_classes: list[str] = Field(
        default_factory=lambda: ["Q131569", "Q1072326", "Q2020153"]
    )


class FetchConfig(BaseModel):
    max_neighbor_entities: int = Field(default=250, ge=0, le=5000)
    hydrate_person_memberships: bool = True
    enrich_wikipedia: bool = True
    language: str = "en"
    wikidata_batch_size: int = Field(default=50, ge=1, le=50)
    request_delay_seconds: float = Field(default=0.25, ge=0.0)
    timeout_seconds: float = Field(default=30.0, gt=0.0)
    user_agent: str = (
        "CaatchIngestionBot/0.1 (https://github.com/caatch; contact@caatch.local)"
    )


class SeedConfig(BaseModel):
    name: str = "historical-politics"
    description: str = ""
    seed_events: list[str] = Field(default_factory=list)
    seed_persons: list[str] = Field(default_factory=list)
    seed_organizations: list[str] = Field(default_factory=list)
    seed_places: list[str] = Field(default_factory=list)
    sparql_discovery: SparqlDiscoveryConfig = Field(
        default_factory=SparqlDiscoveryConfig
    )
    fetch: FetchConfig = Field(default_factory=FetchConfig)

    @classmethod
    def from_yaml(cls, path: Path) -> "SeedConfig":
        raw = yaml.safe_load(path.read_text(encoding="utf-8")) or {}
        return cls.model_validate(raw)
