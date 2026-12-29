# Import all database models to ensure they are registered with SQLModel metadata
from app.models.connection import Connection
from app.models.duplicate_candidate import PersonDuplicateCandidate
from app.models.entity import Entity
from app.models.media import MediaOutlet, PoliticalLeaning, ReliabilityTier
from app.models.projections import (
    AdminOverviewProjection,
    DirtyWorkQueue,
    EventMentionProjection,
    PersonFeedProjection,
    PersonFeedScopeMeta,
    PersonFeedScopeRank,
)
from app.models.reference import GeoScopeConfig, WeightPolicyConfig
from app.models.resilience import EntityAlias, PipelineRun
from app.models.similarity import EntitySimilarity, EntityVector
from app.models.source import SourceReference
from app.models.user import User

__all__ = [
    "AdminOverviewProjection",
    "Connection",
    "DirtyWorkQueue",
    "Entity",
    "EntityAlias",
    "EntitySimilarity",
    "EntityVector",
    "EventMentionProjection",
    "GeoScopeConfig",
    "MediaOutlet",
    "PersonDuplicateCandidate",
    "PersonFeedProjection",
    "PersonFeedScopeMeta",
    "PersonFeedScopeRank",
    "PipelineRun",
    "PoliticalLeaning",
    "ReliabilityTier",
    "SourceReference",
    "User",
    "WeightPolicyConfig",
]
