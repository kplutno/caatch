"""Data source clients for Caatch ingestion."""

from caatch_pipelines.sources.base import RevisionInfo, WikipediaSummary
from caatch_pipelines.sources.wikidata import WikidataClient
from caatch_pipelines.sources.wikipedia import WikipediaClient

__all__ = [
    "RevisionInfo",
    "WikidataClient",
    "WikipediaClient",
    "WikipediaSummary",
]
