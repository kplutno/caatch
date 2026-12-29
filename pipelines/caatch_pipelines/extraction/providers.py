"""Exchangeable LLM provider abstractions & registry for structured article extraction.

Supported out of the box (switchable via `LLMProviderConfig.provider`):
- `none`      : Zero-cost Tier 0+1 only (no external LLM calls).
- `gemini`    : Google Gemini (`gemini-2.5-flash-lite`, `gemini-2.5-flash`) with native JSON schema.
- `openai`    : OpenAI / vLLM / LiteLLM / Together / Groq / DeepSeek (`/v1/chat/completions`).
- `anthropic` : Anthropic Claude (`claude-haiku-4-5`, `claude-sonnet-4-5`) via Messages API.
- `ollama`    : Local self-hosted Ollama (`/api/chat` with `format: json`, e.g. `qwen2.5:3b`).

Custom providers can be registered at runtime via `register_llm_provider(name, factory)`.
"""

import json
import os
import re
from collections.abc import Callable
from typing import Any, Protocol, runtime_checkable

import httpx

from caatch_pipelines.extraction.models import (
    CleanedArticle,
    ExtractedEntity,
    ExtractedRelation,
    LLMProviderConfig,
)
from caatch_pipelines.schemas import is_allowed_connection

_JSON_FENCE_RE = re.compile(r"```(?:json)?\s*(\{.*\})\s*```", re.DOTALL)

SYSTEM_EXTRACTION_PROMPT = """You are a precise political knowledge-graph extractor.
Given a news article headline, lead paragraphs, and optional known candidate entities,
extract ONLY grounded facts explicitly supported by the text.

Return STRICT JSON matching this exact shape:
{
  "entities": [
    {"name": "Exact Name", "entity_type": "person|organization|place|event"}
  ],
  "relations": [
    {
      "source_name": "Name",
      "source_type": "person|organization|place|event",
      "label": "ATTENDED|MEMBER_OF|LOCATED_IN",
      "target_name": "Name",
      "target_type": "person|organization|place|event",
      "description": "Short role or context",
      "evidence": "Verbatim phrase from the article supporting this link",
      "confidence": 0.9,
      "ongoing": false
    }
  ]
}

Rules:
- Allowed relations ONLY:
  person -> ATTENDED -> event
  person -> MEMBER_OF -> organization
  person|event|organization|place -> LOCATED_IN -> place
- Every relation MUST include a verbatim `evidence` substring copied from the article.
- Do NOT invent facts not explicitly stated in the article.
"""


def build_user_prompt(
    article: CleanedArticle, candidate_entities: list[ExtractedEntity]
) -> str:
    """Build a compact, token-efficient prompt containing only lead text & known candidates."""
    candidates_block = ""
    if candidate_entities:
        formatted = ", ".join(
            f"{e.name} ({e.entity_type})" for e in candidate_entities[:25]
        )
        candidates_block = f"\nKnown entities already detected: {formatted}\n"

    return (
        f"Headline: {article.title}\n"
        f"Publisher: {article.publisher or 'Unknown'}\n"
        f"Published: {article.published_at.isoformat() if article.published_at else 'Unknown'}"
        f"{candidates_block}\n"
        f"Article lead:\n{article.lead_text}"
    )


def parse_llm_json_payload(
    raw_text: str,
) -> tuple[list[ExtractedEntity], list[ExtractedRelation]]:
    """Parse and schema-validate raw JSON returned by any LLM provider."""
    cleaned = raw_text.strip()
    fence = _JSON_FENCE_RE.search(cleaned)
    if fence:
        cleaned = fence.group(1)

    start_idx = cleaned.find("{")
    end_idx = cleaned.rfind("}")
    if start_idx == -1 or end_idx <= start_idx:
        return [], []

    try:
        data = json.loads(cleaned[start_idx : end_idx + 1])
    except json.JSONDecodeError:
        return [], []
    if not isinstance(data, dict):
        return [], []

    valid_types = {"person", "organization", "place", "event", "publication"}
    valid_labels = {"ATTENDED", "MEMBER_OF", "LOCATED_IN", "MENTIONS"}

    entities: list[ExtractedEntity] = []
    seen_ent: set[tuple[str, str]] = set()
    for item in data.get("entities") or []:
        if not isinstance(item, dict):
            continue
        name = str(item.get("name") or "").strip()
        etype = str(item.get("entity_type") or "").strip().lower()
        if not name or etype not in valid_types:
            continue
        key = (etype, name.lower())
        if key in seen_ent:
            continue
        seen_ent.add(key)
        entities.append(
            ExtractedEntity(
                name=name,
                entity_type=etype,  # type: ignore[arg-type]
                confidence=float(item.get("confidence") or 0.85),
            )
        )

    relations: list[ExtractedRelation] = []
    seen_rel: set[tuple[str, str, str]] = set()
    for item in data.get("relations") or []:
        if not isinstance(item, dict):
            continue
        src_name = str(item.get("source_name") or "").strip()
        src_type = str(item.get("source_type") or "").strip().lower()
        label = str(item.get("label") or "").strip().upper()
        dst_name = str(item.get("target_name") or "").strip()
        dst_type = str(item.get("target_type") or "").strip().lower()
        if (
            not src_name
            or not dst_name
            or src_type not in valid_types
            or dst_type not in valid_types
            or label not in valid_labels
        ):
            continue
        if not is_allowed_connection(src_type, label, dst_type):
            continue
        rkey = (src_name.lower(), label, dst_name.lower())
        if rkey in seen_rel:
            continue
        seen_rel.add(rkey)
        conf_raw = item.get("confidence", 0.8)
        conf = max(0.0, min(1.0, float(conf_raw)))
        relations.append(
            ExtractedRelation(
                source_name=src_name,
                source_type=src_type,  # type: ignore[arg-type]
                label=label,  # type: ignore[arg-type]
                target_name=dst_name,
                target_type=dst_type,  # type: ignore[arg-type]
                description=str(item.get("description") or "").strip()[:160],
                evidence=str(item.get("evidence") or "").strip()[:260],
                confidence=conf,
                ongoing=bool(item.get("ongoing", False)),
            )
        )

    return entities, relations


@runtime_checkable
class LLMExtractorProvider(Protocol):
    """Protocol implemented by all pluggable Tier-2 extraction LLM providers."""

    @property
    def name(self) -> str: ...

    async def extract(
        self,
        article: CleanedArticle,
        candidate_entities: list[ExtractedEntity],
    ) -> tuple[list[ExtractedEntity], list[ExtractedRelation]]: ...

    async def aclose(self) -> None: ...


class NullLLMProvider:
    """No-op provider used when running strictly Tier 0 + Tier 1 locally ($0 cost)."""

    @property
    def name(self) -> str:
        return "none"

    async def extract(
        self,
        article: CleanedArticle,
        candidate_entities: list[ExtractedEntity],
    ) -> tuple[list[ExtractedEntity], list[ExtractedRelation]]:
        return [], []

    async def aclose(self) -> None:
        return None


class _HttpLLMProviderBase:
    """Shared async HTTP client lifecycle helper for remote/local LLM providers."""

    def __init__(
        self,
        config: LLMProviderConfig,
        *,
        http_client: httpx.AsyncClient | None = None,
    ) -> None:
        self._cfg = config
        self._owns_client = http_client is None
        self._client = http_client or httpx.AsyncClient(
            timeout=config.timeout_seconds,
            follow_redirects=True,
        )

    def _resolve_api_key(self, default_env: str) -> str:
        env_var = self._cfg.api_key_env or default_env
        return os.getenv(env_var, "").strip()

    async def aclose(self) -> None:
        if self._owns_client:
            await self._client.aclose()


class GeminiLLMProvider(_HttpLLMProviderBase):
    """Google Gemini REST provider with native JSON output (`gemini-2.5-flash-lite`, etc.)."""

    @property
    def name(self) -> str:
        return f"gemini:{self._cfg.model}"

    async def extract(
        self,
        article: CleanedArticle,
        candidate_entities: list[ExtractedEntity],
    ) -> tuple[list[ExtractedEntity], list[ExtractedRelation]]:
        api_key = self._resolve_api_key("GEMINI_API_KEY")
        if not api_key:
            return [], []

        base = (
            self._cfg.api_base or "https://generativelanguage.googleapis.com/v1beta"
        ).rstrip("/")
        url = f"{base}/models/{self._cfg.model}:generateContent"
        payload: dict[str, Any] = {
            "systemInstruction": {"parts": [{"text": SYSTEM_EXTRACTION_PROMPT}]},
            "contents": [
                {
                    "role": "user",
                    "parts": [{"text": build_user_prompt(article, candidate_entities)}],
                }
            ],
            "generationConfig": {
                "temperature": self._cfg.temperature,
                "maxOutputTokens": self._cfg.max_output_tokens,
                "responseMimeType": "application/json",
            },
        }
        resp = await self._client.post(url, params={"key": api_key}, json=payload)
        resp.raise_for_status()
        body = resp.json()
        candidates = body.get("candidates") or []
        if not candidates:
            return [], []
        parts = candidates[0].get("content", {}).get("parts") or []
        raw_text = "".join(str(p.get("text") or "") for p in parts)
        return parse_llm_json_payload(raw_text)


class OpenAICompatibleLLMProvider(_HttpLLMProviderBase):
    """Provider for OpenAI, vLLM, LiteLLM, Together, Groq, DeepSeek (`/v1/chat/completions`)."""

    @property
    def name(self) -> str:
        return f"openai:{self._cfg.model}"

    async def extract(
        self,
        article: CleanedArticle,
        candidate_entities: list[ExtractedEntity],
    ) -> tuple[list[ExtractedEntity], list[ExtractedRelation]]:
        api_key = self._resolve_api_key("OPENAI_API_KEY")
        base = (self._cfg.api_base or "https://api.openai.com/v1").rstrip("/")
        if not api_key and base == "https://api.openai.com/v1":
            return [], []

        headers = {"Content-Type": "application/json"}
        if api_key:
            headers["Authorization"] = f"Bearer {api_key}"

        payload: dict[str, Any] = {
            "model": self._cfg.model,
            "temperature": self._cfg.temperature,
            "max_tokens": self._cfg.max_output_tokens,
            "response_format": {"type": "json_object"},
            "messages": [
                {"role": "system", "content": SYSTEM_EXTRACTION_PROMPT},
                {
                    "role": "user",
                    "content": build_user_prompt(article, candidate_entities),
                },
            ],
        }
        resp = await self._client.post(
            f"{base}/chat/completions", headers=headers, json=payload
        )
        resp.raise_for_status()
        choices = resp.json().get("choices") or []
        if not choices:
            return [], []
        raw_text = str(choices[0].get("message", {}).get("content") or "")
        return parse_llm_json_payload(raw_text)


class AnthropicLLMProvider(_HttpLLMProviderBase):
    """Anthropic Claude Messages API provider (`claude-haiku-4-5`, etc.)."""

    @property
    def name(self) -> str:
        return f"anthropic:{self._cfg.model}"

    async def extract(
        self,
        article: CleanedArticle,
        candidate_entities: list[ExtractedEntity],
    ) -> tuple[list[ExtractedEntity], list[ExtractedRelation]]:
        api_key = self._resolve_api_key("ANTHROPIC_API_KEY")
        if not api_key:
            return [], []

        base = (self._cfg.api_base or "https://api.anthropic.com/v1").rstrip("/")
        headers = {
            "Content-Type": "application/json",
            "x-api-key": api_key,
            "anthropic-version": "2023-06-01",
        }
        payload: dict[str, Any] = {
            "model": self._cfg.model,
            "max_tokens": self._cfg.max_output_tokens,
            "temperature": self._cfg.temperature,
            "system": SYSTEM_EXTRACTION_PROMPT,
            "messages": [
                {
                    "role": "user",
                    "content": build_user_prompt(article, candidate_entities),
                }
            ],
        }
        resp = await self._client.post(
            f"{base}/messages", headers=headers, json=payload
        )
        resp.raise_for_status()
        blocks = resp.json().get("content") or []
        raw_text = "".join(
            str(b.get("text") or "")
            for b in blocks
            if isinstance(b, dict) and b.get("type") == "text"
        )
        return parse_llm_json_payload(raw_text)


class OllamaLLMProvider(_HttpLLMProviderBase):
    """Local zero-cost Ollama provider (`qwen2.5:3b`, `llama3.2:3b`, etc.)."""

    @property
    def name(self) -> str:
        return f"ollama:{self._cfg.model}"

    async def extract(
        self,
        article: CleanedArticle,
        candidate_entities: list[ExtractedEntity],
    ) -> tuple[list[ExtractedEntity], list[ExtractedRelation]]:
        base = (self._cfg.api_base or "http://localhost:11434").rstrip("/")
        payload: dict[str, Any] = {
            "model": self._cfg.model,
            "stream": False,
            "format": "json",
            "options": {"temperature": self._cfg.temperature},
            "messages": [
                {"role": "system", "content": SYSTEM_EXTRACTION_PROMPT},
                {
                    "role": "user",
                    "content": build_user_prompt(article, candidate_entities),
                },
            ],
        }
        resp = await self._client.post(f"{base}/api/chat", json=payload)
        resp.raise_for_status()
        raw_text = str(resp.json().get("message", {}).get("content") or "")
        return parse_llm_json_payload(raw_text)


ProviderFactory = Callable[
    [LLMProviderConfig, httpx.AsyncClient | None], LLMExtractorProvider
]

_PROVIDER_REGISTRY: dict[str, ProviderFactory] = {
    "none": lambda _cfg, _http: NullLLMProvider(),
    "gemini": lambda cfg, http: GeminiLLMProvider(cfg, http_client=http),
    "openai": lambda cfg, http: OpenAICompatibleLLMProvider(cfg, http_client=http),
    "anthropic": lambda cfg, http: AnthropicLLMProvider(cfg, http_client=http),
    "ollama": lambda cfg, http: OllamaLLMProvider(cfg, http_client=http),
}


def register_llm_provider(name: str, factory: ProviderFactory) -> None:
    """Register a custom exchangeable LLM extractor provider by name."""
    key = name.strip().lower()
    if not key:
        raise ValueError("Provider name cannot be empty")
    _PROVIDER_REGISTRY[key] = factory


def list_llm_providers() -> list[str]:
    """Return all registered LLM provider names."""
    return sorted(_PROVIDER_REGISTRY.keys())


def build_llm_provider(
    config: LLMProviderConfig,
    *,
    http_client: httpx.AsyncClient | None = None,
) -> LLMExtractorProvider:
    """Instantiate the configured LLM extractor provider from the registry."""
    key = config.provider.strip().lower()
    factory = _PROVIDER_REGISTRY.get(key)
    if factory is None:
        supported = ", ".join(list_llm_providers())
        raise ValueError(
            f"Unknown LLM provider '{config.provider}'. Available: {supported}"
        )
    return factory(config, http_client)
