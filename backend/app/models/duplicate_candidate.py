"""Human-review queue for embedding-discovered potential duplicate Person entities."""

import uuid
from datetime import UTC, datetime

from pydantic import NaiveDatetime
from sqlalchemy import UUID, ForeignKey, Index, Text
from sqlmodel import AutoString, Column, Field, SQLModel


def _utcnow_naive() -> datetime:
    return datetime.now(UTC).replace(tzinfo=None)


class PersonDuplicateCandidate(SQLModel, table=True):
    """Candidate duplicate Person pair surfaced via description/name embeddings for review."""

    __tablename__ = "person_duplicate_candidate"
    __table_args__ = (
        Index("ix_dup_cand_status_score", "status", "similarity_score", "id"),
        Index("ix_dup_cand_pair", "person_a_id", "person_b_id", unique=True),
        Index("ix_dup_cand_person_b", "person_b_id"),
    )

    id: uuid.UUID = Field(
        default_factory=uuid.uuid4,
        sa_column=Column(UUID(as_uuid=True), primary_key=True, default=uuid.uuid4),
    )
    person_a_id: uuid.UUID = Field(
        sa_column=Column(
            UUID(as_uuid=True),
            ForeignKey("entity.id", ondelete="CASCADE"),
            nullable=False,
        )
    )
    person_b_id: uuid.UUID = Field(
        sa_column=Column(
            UUID(as_uuid=True),
            ForeignKey("entity.id", ondelete="CASCADE"),
            nullable=False,
        )
    )
    similarity_score: float = Field(default=0.0)
    description_similarity: float = Field(default=0.0)
    name_similarity: float = Field(default=0.0)
    shared_neighbors: int = Field(default=0)
    match_reasons_json: str | None = Field(
        default=None, sa_column=Column(Text, nullable=True)
    )
    status: str = Field(default="pending", sa_type=AutoString)
    merged_into_id: uuid.UUID | None = Field(
        default=None, sa_column=Column(UUID(as_uuid=True), nullable=True)
    )
    reviewed_by_email: str | None = Field(
        default=None, sa_type=AutoString, max_length=200
    )
    reviewed_at: NaiveDatetime | None = Field(default=None, nullable=True)
    created_at: NaiveDatetime = Field(default_factory=_utcnow_naive)
