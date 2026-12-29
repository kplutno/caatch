"""Shared data structures and protocols for ingestion data sources."""

from dataclasses import dataclass
from datetime import datetime


@dataclass(frozen=True)
class RevisionInfo:
    """Lightweight upstream revision metadata for incremental refresh checks."""

    external_id: str
    revision_id: str | None
    modified: str | None
    missing: bool = False
    redirected_to: str | None = None


@dataclass(frozen=True)
class WikipediaSummary:
    """Normalized summary and permalink metadata from the Wikipedia REST API."""

    title: str
    extract: str | None
    url: str
    permalink_url: str | None
    revision_id: str | None
    fetched_at: datetime
