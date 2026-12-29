"""Editorial human-in-the-loop feedback submitted by admins and moderators."""

import uuid
from datetime import UTC, datetime
from enum import Enum

from pydantic import BaseModel, NaiveDatetime
from pydantic import Field as PydanticField
from sqlmodel import AutoString, Field, SQLModel


class FeedbackCategory(str, Enum):
    DATA_QUALITY = "data_quality"
    ENTITY_ACCURACY = "entity_accuracy"
    MEDIA_RATING = "media_rating"
    EVENT_GROUPING = "event_grouping"
    OTHER = "other"


class FeedbackStatus(str, Enum):
    OPEN = "open"
    RESOLVED = "resolved"


class EditorialFeedback(SQLModel, table=True):
    """Persisted editorial feedback note authored by a moderator or administrator."""

    __tablename__ = "editorial_feedback"
    model_config = {"use_enum_values": True}

    id: uuid.UUID = Field(default_factory=uuid.uuid4, primary_key=True)
    category: FeedbackCategory = Field(
        default=FeedbackCategory.DATA_QUALITY, sa_type=AutoString, index=True
    )
    target_name: str | None = Field(default=None, nullable=True, max_length=200)
    target_entity_id: uuid.UUID | None = Field(default=None, nullable=True, index=True)
    message: str = Field(min_length=3, max_length=2000)
    status: FeedbackStatus = Field(
        default=FeedbackStatus.OPEN, sa_type=AutoString, index=True
    )
    author_id: int | None = Field(default=None, nullable=True, index=True)
    author_email: str = Field(max_length=200)
    author_role: str = Field(max_length=32)
    created_at: NaiveDatetime = Field(
        default_factory=lambda: datetime.now(UTC).replace(tzinfo=None), index=True
    )
    resolved_at: NaiveDatetime | None = Field(default=None, nullable=True)
    resolved_by_email: str | None = Field(default=None, nullable=True, max_length=200)


class EditorialFeedbackCreate(BaseModel):
    category: FeedbackCategory = FeedbackCategory.DATA_QUALITY
    target_name: str | None = PydanticField(default=None, max_length=200)
    target_entity_id: uuid.UUID | None = None
    message: str = PydanticField(min_length=3, max_length=2000)


class EditorialFeedbackUpdate(BaseModel):
    status: FeedbackStatus


class EditorialFeedbackRead(SQLModel):
    model_config = {"use_enum_values": True}

    id: uuid.UUID
    category: FeedbackCategory
    target_name: str | None = None
    target_entity_id: uuid.UUID | None = None
    message: str
    status: FeedbackStatus
    author_email: str
    author_role: str
    created_at: NaiveDatetime
    resolved_at: NaiveDatetime | None = None
    resolved_by_email: str | None = None
