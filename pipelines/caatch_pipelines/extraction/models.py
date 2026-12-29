"""Typed data models and configuration schemas for 3-tier article link extraction."""

from dataclasses import dataclass, field
from datetime import datetime
from typing import Literal

from pydantic import BaseModel, Field

EntityKind = Literal["person", "organization", "place", "event", "publication"]
RelationLabel = Literal["ATTENDED", "MEMBER_OF", "LOCATED_IN", "MENTIONS"]
ExtractionTier = Literal["tier0_dedup", "tier1_local", "tier2_llm"]


class LLMProviderConfig(BaseModel):
    """Exchangeable LLM provider configuration (switchable via YAML or env vars)."""

    provider: str = Field(
        default="none",
        description=(
            "LLM backend: 'none' (Tier 0+1 only), 'gemini', 'openai', "
            "'anthropic', 'ollama', or any custom registered provider."
        ),
    )
    model: str = Field(
        default="gemini-2.5-flash-lite",
        description="Provider model identifier (e.g. gemini-2.5-flash-lite, gpt-4o-mini, qwen2.5:3b).",
    )
    api_base: str | None = Field(
        default=None,
        description="Optional custom base URL (e.g. http://localhost:11434 for Ollama or vLLM/LiteLLM).",
    )
    api_key_env: str = Field(
        default="",
        description="Environment variable holding the provider API key (auto-selected per provider when empty).",
    )
    temperature: float = Field(default=0.0, ge=0.0, le=1.0)
    max_output_tokens: int = Field(default=600, ge=64, le=4096)
    timeout_seconds: float = Field(default=25.0, gt=0.0)


class ExtractionConfig(BaseModel):
    """End-to-end 3-tier article extraction settings."""

    enabled: bool = False
    max_lead_paragraphs: int = Field(default=4, ge=1, le=20)
    max_lead_chars: int = Field(default=2200, ge=300, le=12000)
    simhash_max_hamming: int = Field(
        default=8,
        ge=0,
        le=64,
        description="Near-duplicate wire article threshold (Hamming distance on 64-bit SimHash).",
    )
    tier1_min_confidence_to_skip_llm: float = Field(
        default=0.80,
        ge=0.0,
        le=1.0,
        description="Skip Tier 2 LLM call when Tier 1 finds grounded relations at or above this confidence.",
    )
    require_grounded_evidence: bool = Field(
        default=True,
        description="Drop LLM-extracted relations whose evidence quote cannot be grounded in article text.",
    )
    llm: LLMProviderConfig = Field(default_factory=LLMProviderConfig)


@dataclass(frozen=True)
class CleanedArticle:
    """Normalized article prose & structured metadata produced by Tier 0."""

    url: str
    title: str
    lead_text: str
    publisher: str | None = None
    published_at: datetime | None = None
    modified_at: datetime | None = None
    author: str | None = None
    simhash: int = 0


@dataclass(frozen=True)
class ExtractedEntity:
    """Candidate entity mentioned in an article."""

    name: str
    entity_type: EntityKind
    canonical_id: str | None = None
    confidence: float = 0.8


@dataclass(frozen=True)
class ExtractedRelation:
    """Grounded graph edge candidate extracted from an article."""

    source_name: str
    source_type: EntityKind
    label: RelationLabel
    target_name: str
    target_type: EntityKind
    description: str = ""
    evidence: str = ""
    confidence: float = 0.8
    ongoing: bool = False


@dataclass(frozen=True)
class ExtractionResult:
    """Structured extraction output across Tier 0, Tier 1, and optional Tier 2 LLM."""

    article: CleanedArticle
    tier_used: ExtractionTier
    provider_name: str
    is_wire_duplicate: bool = False
    entities: tuple[ExtractedEntity, ...] = field(default_factory=tuple)
    relations: tuple[ExtractedRelation, ...] = field(default_factory=tuple)
    raw_llm_tokens_est: int = 0
