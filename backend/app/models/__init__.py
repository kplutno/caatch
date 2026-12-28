# Import all database models to ensure they are registered with SQLModel metadata
from app.models.connection import Connection
from app.models.entity import Entity
from app.models.similarity import EntitySimilarity, EntityVector
from app.models.source import SourceReference
from app.models.user import User

__all__ = [
    "Connection",
    "Entity",
    "EntitySimilarity",
    "EntityVector",
    "SourceReference",
    "User",
]
