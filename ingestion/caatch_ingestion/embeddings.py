"""Exchangeable multilingual embedding provider architecture for `caatch-ingestion`.

Defaults to a lightweight CPU-friendly pretrained multilingual Transformer running via
ONNX Runtime (`sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2`, 384-dim,
~220 MB, ~700 texts/sec on CPU, ~50 languages including Polish + all EU languages).

Designed so the embedding model or serving backend can be swapped later via environment
variables or Helm values with ZERO code changes:
  - `CAATCH_EMBEDDING_BACKEND=fastembed` (default): local CPU ONNX model
    (`sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2`, `minishlab/potion-multilingual-128M`,
    `intfloat/multilingual-e5-large`, etc.)
  - `CAATCH_EMBEDDING_BACKEND=openai_compat`: any OpenAI-compatible HTTP `/embeddings`
    endpoint (OpenAI, Gemini OpenAI-compat, vLLM, HuggingFace TEI, Ollama)
  - `CAATCH_EMBEDDING_BACKEND=hash`: zero-dependency offline fallback
  - Custom providers can be registered via `register_embedding_provider(name, factory)`.

Vector version tags (`pub_<slug>`, `event_<slug>`) are derived automatically from the
active provider + model so upgrading to a new model triggers clean incremental backfill
without altering database schemas or clustering code.

No `global` variables are used: all state lives inside explicit container/registry objects.
"""

from __future__ import annotations

import hashlib
import math
import os
import re
import unicodedata
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from typing import Any, Protocol, runtime_checkable

import httpx
import numpy as np

DEFAULT_EMBEDDING_BACKEND = "fastembed"
DEFAULT_EMBEDDING_MODEL = "sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2"
DEFAULT_EMBEDDING_DIM = 384
DEFAULT_EMBEDDING_THREADS = 2

_WS_RE = re.compile(r"\s+")
_WORD_RE = re.compile(r"[a-z0-9]{3,}")
_SLUG_RE = re.compile(r"[^a-z0-9]+")
_LATIN_TRANSLIT = str.maketrans(
    {
        "ł": "l",
        "Ł": "L",
        "ß": "ss",
        "ø": "o",
        "Ø": "O",
        "æ": "ae",
        "Æ": "AE",
        "œ": "oe",
        "Œ": "OE",
        "đ": "d",
        "Đ": "D",
    }
)


def derive_model_version_slug(backend: str, model_name: str) -> str:
    """Derive a stable, compact vector_version slug for any (backend, model_name) pair."""
    if backend == "fastembed" and model_name == DEFAULT_EMBEDDING_MODEL:
        return "paraphrase_minilm_v1"
    raw = model_name.rsplit("/", 1)[-1].lower()
    cleaned = _SLUG_RE.sub("_", raw).strip("_")[:36] or "model"
    return f"{backend}_{cleaned}"


PUB_VECTOR_VERSION = f"pub_{derive_model_version_slug(DEFAULT_EMBEDDING_BACKEND, DEFAULT_EMBEDDING_MODEL)}"
EVENT_VECTOR_VERSION = f"event_{derive_model_version_slug(DEFAULT_EMBEDDING_BACKEND, DEFAULT_EMBEDDING_MODEL)}"


def format_embedding_text(
    *,
    title: str | None,
    description: str | None = None,
    country_code: str | None = None,
    max_chars: int = 420,
) -> str:
    """Format an entity headline + lead excerpt into compact text for multilingual embeddings.

    Intentionally avoids prepending `[CC]` country codes to non-empty headlines so articles
    covering the same story across languages (Polish, German, Spanish, French, English, etc.)
    align purely by semantic topic rather than clustering by publishing country.
    """
    parts: list[str] = []
    clean_title = _WS_RE.sub(" ", (title or "").strip())
    if clean_title:
        parts.append(clean_title)
    clean_desc = _WS_RE.sub(" ", (description or "").strip())
    if clean_desc and clean_desc.lower() != clean_title.lower():
        if len(clean_desc) > 240:
            clean_desc = clean_desc[:240].rsplit(" ", 1)[0]
        parts.append(clean_desc)
    text = ". ".join(parts)
    if not text and country_code:
        text = f"[{country_code.upper()}]"
    return text[:max_chars].strip()


def _l2_normalize_vectors(vectors: Sequence[Sequence[float]]) -> list[list[float]]:
    out: list[list[float]] = []
    for raw in vectors:
        arr = np.asarray(raw, dtype=np.float32)
        norm = float(np.linalg.norm(arr))
        if norm > 0.0:
            arr = arr / norm
        out.append([round(float(x), 5) for x in arr.tolist()])
    return out


def _fallback_hash_embed(text: str, dim: int = DEFAULT_EMBEDDING_DIM) -> list[float]:
    """Deterministic unit-norm hash projection used when `backend='hash'` is selected."""
    trans = text.translate(_LATIN_TRANSLIT)
    folded = "".join(
        ch
        for ch in unicodedata.normalize("NFKD", trans)
        if not unicodedata.combining(ch)
    ).lower()
    words = _WORD_RE.findall(folded)
    vec = [0.0] * dim
    for w in words:
        feats = [f"w:{w}"]
        if len(w) >= 4:
            feats.append(f"p4:{w[:4]}")
        for feat in feats:
            digest = hashlib.blake2b(feat.encode("utf-8"), digest_size=8).digest()
            bucket = int.from_bytes(digest[:4], "little") % dim
            sign = 1.0 if (digest[4] & 1) == 0 else -1.0
            vec[bucket] += sign
    norm = math.sqrt(sum(x * x for x in vec))
    if norm > 0.0:
        return [round(x / norm, 5) for x in vec]
    return vec


@dataclass(frozen=True)
class EmbeddingConfig:
    backend: str = DEFAULT_EMBEDDING_BACKEND
    model_name: str = DEFAULT_EMBEDDING_MODEL
    cache_dir: str | None = None
    api_base: str | None = None
    api_key: str | None = None
    threads: int = DEFAULT_EMBEDDING_THREADS
    batch_size: int = 64
    timeout_seconds: float = 30.0
    dim_override: int | None = None

    @classmethod
    def from_env(cls) -> EmbeddingConfig:
        backend = (
            os.getenv("CAATCH_EMBEDDING_BACKEND", DEFAULT_EMBEDDING_BACKEND)
            .strip()
            .lower()
            or DEFAULT_EMBEDDING_BACKEND
        )
        model_name = (
            os.getenv("CAATCH_EMBEDDING_MODEL", DEFAULT_EMBEDDING_MODEL).strip()
            or DEFAULT_EMBEDDING_MODEL
        )
        cache_dir = os.getenv("FASTEMBED_CACHE_PATH", "").strip() or None
        api_base = os.getenv("CAATCH_EMBEDDING_API_BASE", "").strip() or None
        api_key = os.getenv("CAATCH_EMBEDDING_API_KEY", "").strip() or None
        raw_threads = os.getenv("CAATCH_EMBEDDING_THREADS", "").strip()
        threads = (
            max(1, int(raw_threads))
            if raw_threads.isdigit()
            else DEFAULT_EMBEDDING_THREADS
        )
        raw_batch = os.getenv("CAATCH_EMBEDDING_BATCH_SIZE", "").strip()
        batch_size = max(1, int(raw_batch)) if raw_batch.isdigit() else 64
        raw_dim = os.getenv("CAATCH_EMBEDDING_DIM", "").strip()
        dim_override = int(raw_dim) if raw_dim.isdigit() else None
        return cls(
            backend=backend,
            model_name=model_name,
            cache_dir=cache_dir,
            api_base=api_base,
            api_key=api_key,
            threads=threads,
            batch_size=batch_size,
            dim_override=dim_override,
        )


@runtime_checkable
class EmbeddingProvider(Protocol):
    """Exchangeable contract for any local CPU ONNX, remote API, or custom embedder."""

    @property
    def backend(self) -> str: ...

    @property
    def model_name(self) -> str: ...

    @property
    def dim(self) -> int: ...

    @property
    def pub_vector_version(self) -> str: ...

    @property
    def event_vector_version(self) -> str: ...

    def warm_up(self) -> int: ...

    def embed_texts(
        self, texts: Sequence[str], *, batch_size: int | None = None
    ) -> list[list[float]]: ...

    def embed_one(self, text: str) -> list[float]: ...


class _BaseEmbeddingProvider:
    """Shared version-tag & single-item helpers for exchangeable embedding providers."""

    def __init__(self, config: EmbeddingConfig) -> None:
        self._config = config
        self._dim = config.dim_override or DEFAULT_EMBEDDING_DIM
        self._slug = derive_model_version_slug(config.backend, config.model_name)

    @property
    def backend(self) -> str:
        return self._config.backend

    @property
    def model_name(self) -> str:
        return self._config.model_name

    @property
    def dim(self) -> int:
        return self._dim

    @property
    def pub_vector_version(self) -> str:
        return f"pub_{self._slug}"

    @property
    def event_vector_version(self) -> str:
        return f"event_{self._slug}"

    def embed_texts(
        self, texts: Sequence[str], *, batch_size: int | None = None
    ) -> list[list[float]]:
        raise NotImplementedError

    def embed_one(self, text: str) -> list[float]:
        return self.embed_texts([text])[0]

    def warm_up(self) -> int:
        vecs = self.embed_texts(["Caatch multilingual embedding warmup"])
        return len(vecs[0]) if vecs else self._dim


class FastEmbedProvider(_BaseEmbeddingProvider):
    """Lightweight local CPU ONNX pretrained embedding provider (FastEmbed)."""

    def __init__(self, config: EmbeddingConfig | None = None) -> None:
        super().__init__(config or EmbeddingConfig.from_env())
        self._model: Any = None

    def _ensure_loaded(self) -> Any:
        if self._model is None:
            from fastembed import TextEmbedding

            kwargs: dict[str, Any] = {
                "model_name": self._config.model_name,
                "threads": self._config.threads,
            }
            if self._config.cache_dir:
                kwargs["cache_dir"] = self._config.cache_dir
            self._model = TextEmbedding(**kwargs)
            self._dim = int(getattr(self._model, "embedding_size", self._dim))
        return self._model

    def embed_texts(
        self, texts: Sequence[str], *, batch_size: int | None = None
    ) -> list[list[float]]:
        if not texts:
            return []
        normalized = [t.strip() if t and t.strip() else "untitled" for t in texts]
        model = self._ensure_loaded()
        eff_batch = batch_size or self._config.batch_size
        raw_vecs = list(model.embed(normalized, batch_size=eff_batch))
        out = _l2_normalize_vectors(raw_vecs)
        if out:
            self._dim = len(out[0])
        return out


class OpenAICompatEmbeddingProvider(_BaseEmbeddingProvider):
    """Exchangeable HTTP provider for OpenAI, Gemini, vLLM, HuggingFace TEI, or Ollama."""

    def __init__(
        self,
        config: EmbeddingConfig,
        *,
        http_client: httpx.Client | None = None,
    ) -> None:
        super().__init__(config)
        self._client = http_client

    def embed_texts(
        self, texts: Sequence[str], *, batch_size: int | None = None
    ) -> list[list[float]]:
        if not texts:
            return []
        if not self._config.api_base:
            raise ValueError(
                "CAATCH_EMBEDDING_API_BASE is required for backend='openai_compat'"
            )
        normalized = [t.strip() if t and t.strip() else "untitled" for t in texts]
        eff_batch = batch_size or self._config.batch_size
        url = f"{self._config.api_base.rstrip('/')}/embeddings"
        headers = {"Content-Type": "application/json"}
        if self._config.api_key:
            headers["Authorization"] = f"Bearer {self._config.api_key}"

        own_client = self._client is None
        client = self._client or httpx.Client(timeout=self._config.timeout_seconds)
        results: list[list[float]] = []
        try:
            for off in range(0, len(normalized), eff_batch):
                chunk = normalized[off : off + eff_batch]
                payload: dict[str, Any] = {
                    "model": self._config.model_name,
                    "input": chunk,
                }
                if self._config.dim_override is not None:
                    payload["dimensions"] = self._config.dim_override
                resp = client.post(url, json=payload, headers=headers)
                resp.raise_for_status()
                body = resp.json()
                items = sorted(body["data"], key=lambda item: int(item.get("index", 0)))
                results.extend(
                    _l2_normalize_vectors([item["embedding"] for item in items])
                )
        finally:
            if own_client:
                client.close()

        if results:
            self._dim = len(results[0])
        return results


class HashEmbeddingProvider(_BaseEmbeddingProvider):
    """Deterministic zero-dependency offline fallback embedding provider."""

    def __init__(self, config: EmbeddingConfig | None = None) -> None:
        cfg = config or EmbeddingConfig(backend="hash", model_name="hash-v1")
        super().__init__(cfg)

    def embed_texts(
        self, texts: Sequence[str], *, batch_size: int | None = None
    ) -> list[list[float]]:
        if not texts:
            return []
        normalized = [t.strip() if t and t.strip() else "untitled" for t in texts]
        return [_fallback_hash_embed(t, dim=self._dim) for t in normalized]


# Backward-compatible alias for the default local CPU ONNX provider
PretrainedMultilingualEmbedder = FastEmbedProvider

ProviderFactory = Callable[[EmbeddingConfig], EmbeddingProvider]


class _ProviderRegistry:
    """Registry + lazy cached default instance container (no Python `global` statements)."""

    def __init__(self) -> None:
        self._factories: dict[str, ProviderFactory] = {
            "fastembed": FastEmbedProvider,
            "openai_compat": OpenAICompatEmbeddingProvider,
            "hash": HashEmbeddingProvider,
        }
        self._cached_key: EmbeddingConfig | None = None
        self._cached_provider: EmbeddingProvider | None = None

    def register(self, name: str, factory: ProviderFactory) -> None:
        self._factories[name.strip().lower()] = factory

    def list_names(self) -> list[str]:
        return sorted(self._factories.keys())

    def create(self, config: EmbeddingConfig) -> EmbeddingProvider:
        key = config.backend.strip().lower()
        factory = self._factories.get(key)
        if factory is None:
            available = ", ".join(self.list_names())
            raise ValueError(
                f"Unknown embedding backend '{config.backend}'. Available: {available}"
            )
        return factory(config)

    def get_default(self) -> EmbeddingProvider:
        cfg = EmbeddingConfig.from_env()
        if self._cached_provider is None or self._cached_key != cfg:
            self._cached_key = cfg
            self._cached_provider = self.create(cfg)
        return self._cached_provider


_REGISTRY = _ProviderRegistry()


def register_embedding_provider(name: str, factory: ProviderFactory) -> None:
    """Register a custom exchangeable embedding provider backend."""
    _REGISTRY.register(name, factory)


def list_embedding_providers() -> list[str]:
    """List all registered exchangeable embedding provider backends."""
    return _REGISTRY.list_names()


def create_embedding_provider(
    config: EmbeddingConfig | None = None,
) -> EmbeddingProvider:
    """Instantiate an embedding provider from explicit config or environment variables."""
    return _REGISTRY.create(config or EmbeddingConfig.from_env())


def get_default_embedder() -> EmbeddingProvider:
    """Return the lazily initialized default embedding provider for active env config."""
    return _REGISTRY.get_default()
