"""Data source clients for Caatch ingestion."""

from caatch_ingestion.sources.base import RevisionInfo, WikipediaSummary
from caatch_ingestion.sources.wikidata import WikidataClient
from caatch_ingestion.sources.wikipedia import WikipediaClient

__all__ = [
    "RevisionInfo",
    "WikidataClient",
    "WikipediaClient",
    "WikipediaSummary",
]
