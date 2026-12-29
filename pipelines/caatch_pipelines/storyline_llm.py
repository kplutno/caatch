"""Pluggable LLM-backed Storyline Headline & Summary synthesis contract.

Decouples artificial Storyline title/description generation from clustering so the
pipeline runs zero-cost deterministic synthesis (`provider="heuristic"`) by default,
while allowing one-config swap to a tiny CPU-runnable local LLM (`ollama`, `llamacpp`,
`llama-server` via `openai`) or hosted API (`gemini`, `openai`, `anthropic`).

Recommended tiny CPU-runnable models for multilingual newsroom headlines:
- `qwen2.5:1.5b` (Ollama / Q4_K_M ~1.0 GB RAM) — best CPU multilingual quality (PL/DE/ES/FR/TR -> EN)
- `qwen2.5:0.5b` (Ollama / Q4_K_M ~380 MB RAM) — ultra-lightweight multilingual CPU option
- `gemma3:1b`    (Ollama / Q4_K_M ~800 MB RAM) — crisp factual English summaries on CPU
- `smollm2:360m` (Ollama / Q4_K_M ~270 MB RAM) — minimal English-only CPU option

Every LLM response passes strict JSON parsing and newsroom post-validation; any
failure, timeout, clickbait leak, or verbatim headline copy safely falls back to the
deterministic heuristic synthesizer.
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import re
from collections.abc import Callable, Sequence
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Protocol, runtime_checkable

import httpx

try:
    from llama_cpp import Llama as _LlamaCppModel
except ImportError:  # pragma: no cover - optional extra
    _LlamaCppModel = None

from caatch_pipelines.storyline_i18n import (
    DEFAULT_STORYLINE_LANGUAGE,
    LANGUAGE_DISPLAY_NAMES,
    is_likely_english,
    resolve_storyline_language,
)

logger = logging.getLogger("caatch_pipelines.storyline_llm")

_JSON_FENCE_RE = re.compile(r"```(?:json)?\s*(\{.*?\})\s*```", re.DOTALL)
_TRUNCATED_RE = re.compile(r"(?:\u2026|\.\.\.)\s*$")
_TRAILING_OUTLET_RE = re.compile(
    r"\s+(?:[|\u2014\u2013«]|-(?=\s+[A-Z]))\s+[^|\u2014\u2013«-]{2,40}$"
)
_NOISE_RE = re.compile(
    r"(?:^today\s+in\s+|\broundup\b|^top\s+stories\s+of\b|\bnews\s+quiz\b|\bpodcast\s*[:\-])",
    re.IGNORECASE,
)
_GENERIC_TEMPLATE_RE = re.compile(
    r"^(?:[A-Z][A-Za-zÀ-ÿ\s–\-&']{1,40}:?\s+)?"
    r"(?:Political\s*&\s*Regional|Regional|Key|Major|Ongoing|Parliamentary\s*&\s*Legal)?\s*"
    r"Developments\.?$",
    re.IGNORECASE,
)
_GENERIC_DESC_RE = re.compile(
    r"(?:\b\d+\s+related\s+events?\s+across\b|"
    r"\bdiscuss(?:es|ing)?\s+major\s+developments\b|"
    r"\bongoing\s+(?:political|regional)\s+developments\b|"
    r"\brecent\s+news\s+coverage\b|"
    r"\bkey\s+developments\s+involving\b)",
    re.IGNORECASE,
)

STORYLINE_LLM_PROMPT_VERSION = "v2_rich_desc"


def build_storyline_system_prompt(
    target_language: str = DEFAULT_STORYLINE_LANGUAGE,
) -> str:
    """Build the system prompt instructing any pluggable LLM to write distinct Storyline titles & rich descriptions."""
    code = resolve_storyline_language(target_language)
    lang_name = LANGUAGE_DISPLAY_NAMES.get(code, "English")
    return (
        "You are a neutral international newsroom editor.\n"
        "Given related article headlines (possibly in multiple languages), snippets, key people, and countries,\n"
        f"write ONE specific, distinctive Storyline title (1-2 short factual {lang_name} sentences) "
        f"and ONE informative 2-3 sentence {lang_name} description.\n\n"
        "Return STRICT JSON only:\n"
        f'{{"title": "<specific neutral {lang_name} title, 1-2 crisp sentences, 50-200 chars>", '
        f'"description": "<2-3 concrete factual {lang_name} sentences explaining who is involved, what happened, and why it matters, 120-380 chars>"}}\n\n'
        "Rules:\n"
        f"- Write strictly in clear, neutral {lang_name} even when input headlines are in Polish, Russian, Spanish, German, French, Greek, or other languages.\n"
        "- Be concrete and distinctive: state WHO did WHAT, WHERE, and the key issue, reaction, or consequence.\n"
        "- The description MUST add real factual context beyond the title (actors, cause, stakes, reactions) and end on complete sentences.\n"
        "- NEVER write generic labels or filler like 'Poland Political & Regional Developments', 'Key Developments', 'Major Developments in 2026', or 'N related events across M countries'.\n"
        "- NEVER copy any single source headline verbatim when multiple headlines are provided.\n"
        "- NEVER include clickbait, exclamation marks, news outlet names, or trailing ellipses.\n"
    )


STORYLINE_SYSTEM_PROMPT = build_storyline_system_prompt(DEFAULT_STORYLINE_LANGUAGE)


@dataclass(frozen=True)
class StorylineNamingInput:
    """Structured context passed to any StorylineTitleProvider."""

    member_headlines: tuple[str, ...]
    top_people: tuple[str, ...] = ()
    country_names: tuple[str, ...] = ()
    event_size: str = "minor"
    event_scope: str = "national"
    subevent_count: int = 1
    earliest: datetime | None = None
    latest: datetime | None = None
    target_language: str = DEFAULT_STORYLINE_LANGUAGE


@dataclass(frozen=True)
class StorylineNamingOutput:
    """Validated title + optional concise 1-sentence description."""

    title: str
    description: str | None = None
    provider: str = "heuristic"


@dataclass(frozen=True)
class StorylineLLMConfig:
    """Exchangeable configuration for Storyline headline/summary synthesis."""

    provider: str = "heuristic"
    model: str = "qwen2.5:1.5b"
    target_language: str = DEFAULT_STORYLINE_LANGUAGE
    api_base: str | None = None
    api_key_env: str | None = None
    model_path: str | None = None
    temperature: float = 0.15
    max_output_tokens: int = 260
    timeout_seconds: float = 45.0
    max_llm_calls_per_run: int = 80
    min_subevents_for_llm: int = 1
    cpu_threads: int = 6
    concurrency: int = 4
    extra_headers: dict[str, str] = field(default_factory=dict)

    @classmethod
    def from_env(cls) -> StorylineLLMConfig:
        """Build StorylineLLMConfig from `CAATCH_STORYLINE_LLM_*` environment variables."""
        provider = (
            os.getenv("CAATCH_STORYLINE_LLM_PROVIDER", "heuristic").strip().lower()
        )
        model = os.getenv("CAATCH_STORYLINE_LLM_MODEL", "qwen2.5:1.5b").strip()
        target_language = resolve_storyline_language(
            os.getenv("CAATCH_STORYLINE_LANGUAGE")
        )
        api_base = os.getenv("CAATCH_STORYLINE_LLM_API_BASE", "").strip() or None
        api_key_env = os.getenv("CAATCH_STORYLINE_LLM_API_KEY_ENV", "").strip() or None
        model_path = os.getenv("CAATCH_STORYLINE_LLM_MODEL_PATH", "").strip() or None
        try:
            max_calls = int(os.getenv("CAATCH_STORYLINE_LLM_MAX_CALLS", "80"))
        except ValueError:
            max_calls = 80
        try:
            min_sub = int(os.getenv("CAATCH_STORYLINE_LLM_MIN_SUBEVENTS", "1"))
        except ValueError:
            min_sub = 1
        try:
            timeout_s = float(os.getenv("CAATCH_STORYLINE_LLM_TIMEOUT", "45.0"))
        except ValueError:
            timeout_s = 45.0
        try:
            threads = int(os.getenv("CAATCH_STORYLINE_LLM_THREADS", "6"))
        except ValueError:
            threads = 6
        try:
            concurrency = int(os.getenv("CAATCH_STORYLINE_LLM_CONCURRENCY", "4"))
        except ValueError:
            concurrency = 4
        return cls(
            provider=provider or "heuristic",
            model=model or "qwen2.5:1.5b",
            target_language=target_language,
            api_base=api_base,
            api_key_env=api_key_env,
            model_path=model_path,
            timeout_seconds=max(1.0, timeout_s),
            max_llm_calls_per_run=max(0, max_calls),
            min_subevents_for_llm=max(1, min_sub),
            cpu_threads=max(1, threads),
            concurrency=max(1, min(16, concurrency)),
        )


def build_storyline_user_prompt(inp: StorylineNamingInput) -> str:
    """Build a compact, token-efficient prompt (~120-260 tokens) for tiny CPU LLMs."""
    headlines = [h.strip() for h in inp.member_headlines if h and h.strip()][:10]
    lines = [
        f"Scope: {inp.event_scope} | Size: {inp.event_size} | Developments: {inp.subevent_count}",
    ]
    if inp.country_names:
        lines.append(f"Countries: {', '.join(inp.country_names[:6])}")
    if inp.top_people:
        lines.append(f"Key people: {', '.join(inp.top_people[:5])}")
    if inp.earliest:
        lines.append(f"Date: {inp.earliest.strftime('%Y-%m-%d')}")
    lines.append("Cluster headlines:")
    for idx, h in enumerate(headlines, start=1):
        lines.append(f"{idx}. {h[:140]}")
    return "\n".join(lines)


def _strip_proper_names_for_lang_check(text: str, proper_names: Sequence[str]) -> str:
    """Remove known native-spelled person/country names before checking English prose."""
    cleaned = text
    for name in proper_names:
        for tok in name.split():
            if len(tok) >= 3:
                cleaned = re.sub(
                    rf"\b{re.escape(tok)}\b", " ", cleaned, flags=re.IGNORECASE
                )
    return re.sub(r"\s+", " ", cleaned).strip()


def sanitize_and_validate_naming(
    raw_title: str | None,
    raw_description: str | None,
    *,
    member_headlines: Sequence[str],
    provider_name: str,
    target_language: str = DEFAULT_STORYLINE_LANGUAGE,
    allowed_proper_names: Sequence[str] = (),
) -> StorylineNamingOutput | None:
    """Validate and clean an LLM-produced 1-2 sentence Storyline title & summary.

    Returns None when output fails newsroom guardrails so callers fall back safely.
    """
    if not raw_title:
        return None
    title = re.sub(r"\s+", " ", raw_title).strip().strip("\"'“”„`")
    title = _TRAILING_OUTLET_RE.sub("", title).strip()
    title = title.rstrip("!?:;,-–—")
    # Preserve sentence-ending period for multi-sentence titles, strip only on short headline phrases
    sentences = [s.strip() for s in re.split(r"(?<=[.!?])\s+", title) if s.strip()]
    if len(sentences) > 2:
        title = " ".join(sentences[:2])
    elif len(sentences) == 1 and len(title) <= 84:
        title = title.rstrip(".")
    if len(title) < 8 or len(title) > 240:
        return None
    if len(title.split()) < 2:
        return None
    if (
        _TRUNCATED_RE.search(title)
        or _NOISE_RE.search(title)
        or _GENERIC_TEMPLATE_RE.match(title)
    ):
        return None

    # Enforce target language (strict English check after stripping native proper names)
    if resolve_storyline_language(target_language) == "en":
        lang_probe = _strip_proper_names_for_lang_check(title, allowed_proper_names)
        if lang_probe and not is_likely_english(lang_probe):
            return None

    # Reject verbatim headline copies on multi-event clusters
    if len(member_headlines) >= 3:
        norm_title = title.rstrip(".").lower()
        for h in member_headlines:
            if h.strip().rstrip(".").lower() == norm_title:
                return None

    if len(title) > 220:
        title = title[:217].rsplit(" ", 1)[0].rstrip(",;:- ") + "."

    desc: str | None = None
    if raw_description:
        cand = re.sub(r"\s+", " ", raw_description).strip().strip("\"'“”„`")
        if (
            24 <= len(cand) <= 600
            and not _NOISE_RE.search(cand)
            and not _GENERIC_DESC_RE.search(cand)
            and not _TRUNCATED_RE.search(cand)
        ):
            # Keep up to 3 complete sentences cleanly within 420 chars (never chop mid-clause!)
            desc_sents = [
                s.strip() for s in re.split(r"(?<=[.!?])\s+", cand) if s.strip()
            ]
            chosen_sents: list[str] = []
            for sent in desc_sents[:3]:
                if not sent.endswith((".", "!", "?")):
                    sent += "."
                candidate_join = " ".join((*chosen_sents, sent))
                if len(candidate_join) <= 420:
                    chosen_sents.append(sent)
                elif not chosen_sents:
                    chosen_sents.append(
                        sent[:417].rsplit(" ", 1)[0].rstrip(",;:- ") + "."
                    )
                    break
                else:
                    break
            assembled = " ".join(chosen_sents).strip()
            if assembled and assembled.rstrip(".").lower() != title.rstrip(".").lower():
                if resolve_storyline_language(target_language) == "en":
                    desc_probe = _strip_proper_names_for_lang_check(
                        assembled, allowed_proper_names
                    )
                    if not desc_probe or is_likely_english(desc_probe):
                        desc = assembled
                else:
                    desc = assembled

    return StorylineNamingOutput(
        title=title,
        description=desc,
        provider=provider_name,
    )


def parse_storyline_llm_json(
    raw_text: str,
    *,
    member_headlines: Sequence[str],
    provider_name: str,
    target_language: str = DEFAULT_STORYLINE_LANGUAGE,
    allowed_proper_names: Sequence[str] = (),
) -> StorylineNamingOutput | None:
    """Extract and validate `{"title": ..., "description": ...}` from LLM text."""
    cleaned = raw_text.strip()
    fence = _JSON_FENCE_RE.search(cleaned)
    if fence:
        cleaned = fence.group(1)

    start_idx = cleaned.find("{")
    end_idx = cleaned.rfind("}")
    if start_idx == -1 or end_idx <= start_idx:
        return None

    try:
        payload = json.loads(cleaned[start_idx : end_idx + 1])
    except json.JSONDecodeError:
        return None
    if not isinstance(payload, dict):
        return None

    title_val = payload.get("title")
    desc_val = payload.get("description")
    return sanitize_and_validate_naming(
        str(title_val) if isinstance(title_val, str) else None,
        str(desc_val) if isinstance(desc_val, str) else None,
        member_headlines=member_headlines,
        provider_name=provider_name,
        target_language=target_language,
        allowed_proper_names=allowed_proper_names,
    )


@runtime_checkable
class StorylineTitleProvider(Protocol):
    """Protocol implemented by all pluggable Storyline headline/summary providers."""

    @property
    def name(self) -> str: ...

    @property
    def is_llm(self) -> bool: ...

    async def generate(
        self, inp: StorylineNamingInput
    ) -> StorylineNamingOutput | None: ...

    async def aclose(self) -> None: ...


class HeuristicStorylineProvider:
    """Default zero-cost provider delegating to deterministic newsroom synthesis."""

    @property
    def name(self) -> str:
        return "heuristic"

    @property
    def is_llm(self) -> bool:
        return False

    async def generate(self, inp: StorylineNamingInput) -> StorylineNamingOutput | None:
        _ = inp
        # Returning None signals the caller to use the built-in heuristic synthesizer directly
        return None

    async def aclose(self) -> None:
        return None


class _HttpStorylineProviderBase:
    def __init__(
        self,
        config: StorylineLLMConfig,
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

    @property
    def is_llm(self) -> bool:
        return True

    async def aclose(self) -> None:
        if self._owns_client:
            await self._client.aclose()


class OllamaStorylineProvider(_HttpStorylineProviderBase):
    """Local CPU-friendly Ollama provider (`qwen2.5:0.5b`, `qwen2.5:1.5b`, `gemma3:1b`, `smollm2:360m`)."""

    @property
    def name(self) -> str:
        return f"ollama:{self._cfg.model}"

    async def generate(self, inp: StorylineNamingInput) -> StorylineNamingOutput | None:
        base = (self._cfg.api_base or "http://localhost:11434").rstrip("/")
        payload: dict[str, Any] = {
            "model": self._cfg.model,
            "stream": False,
            "format": "json",
            "options": {
                "temperature": self._cfg.temperature,
                "num_predict": self._cfg.max_output_tokens,
                "num_thread": self._cfg.cpu_threads,
            },
            "messages": [
                {
                    "role": "system",
                    "content": build_storyline_system_prompt(inp.target_language),
                },
                {"role": "user", "content": build_storyline_user_prompt(inp)},
            ],
        }
        raw_text = ""
        for attempt in range(3):
            try:
                resp = await self._client.post(f"{base}/api/chat", json=payload)
                resp.raise_for_status()
                raw_text = str(resp.json().get("message", {}).get("content") or "")
                break
            except (httpx.ConnectError, httpx.RemoteProtocolError) as exc:
                if attempt < 2:
                    logger.warning(
                        "Ollama transient connection error (%s, attempt %d/3) — retrying: %s",
                        self.name,
                        attempt + 1,
                        exc,
                    )
                    await asyncio.sleep(2.5 * (attempt + 1))
                    continue
                logger.warning(
                    "Ollama storyline naming failed (%s): %s", self.name, exc
                )
                return None
            except (httpx.HTTPError, httpx.TimeoutException, ValueError) as exc:
                logger.warning(
                    "Ollama storyline naming failed (%s): %s", self.name, exc
                )
                return None
        return parse_storyline_llm_json(
            raw_text,
            member_headlines=inp.member_headlines,
            provider_name=self.name,
            target_language=inp.target_language,
            allowed_proper_names=(*inp.top_people, *inp.country_names),
        )


class OpenAICompatStorylineProvider(_HttpStorylineProviderBase):
    """OpenAI / llama-server / vLLM / LiteLLM / Groq / Together (`/v1/chat/completions`)."""

    @property
    def name(self) -> str:
        return f"openai:{self._cfg.model}"

    async def generate(self, inp: StorylineNamingInput) -> StorylineNamingOutput | None:
        api_key = self._resolve_api_key("OPENAI_API_KEY")
        base = (self._cfg.api_base or "https://api.openai.com/v1").rstrip("/")
        if not api_key and base == "https://api.openai.com/v1":
            return None
        headers = {"Content-Type": "application/json", **self._cfg.extra_headers}
        if api_key:
            headers["Authorization"] = f"Bearer {api_key}"
        payload: dict[str, Any] = {
            "model": self._cfg.model,
            "temperature": self._cfg.temperature,
            "max_tokens": self._cfg.max_output_tokens,
            "response_format": {"type": "json_object"},
            "messages": [
                {
                    "role": "system",
                    "content": build_storyline_system_prompt(inp.target_language),
                },
                {"role": "user", "content": build_storyline_user_prompt(inp)},
            ],
        }
        try:
            resp = await self._client.post(
                f"{base}/chat/completions", headers=headers, json=payload
            )
            resp.raise_for_status()
            choices = resp.json().get("choices") or []
            if not choices:
                return None
            raw_text = str(choices[0].get("message", {}).get("content") or "")
        except (httpx.HTTPError, httpx.TimeoutException, ValueError) as exc:
            logger.warning(
                "OpenAI-compat storyline naming failed (%s): %s", self.name, exc
            )
            return None
        return parse_storyline_llm_json(
            raw_text,
            member_headlines=inp.member_headlines,
            provider_name=self.name,
            target_language=inp.target_language,
            allowed_proper_names=(*inp.top_people, *inp.country_names),
        )


class GeminiStorylineProvider(_HttpStorylineProviderBase):
    """Google Gemini REST provider (`gemini-2.5-flash-lite`, `gemini-2.5-flash`)."""

    @property
    def name(self) -> str:
        return f"gemini:{self._cfg.model}"

    async def generate(self, inp: StorylineNamingInput) -> StorylineNamingOutput | None:
        api_key = self._resolve_api_key("GEMINI_API_KEY")
        if not api_key:
            return None
        base = (
            self._cfg.api_base or "https://generativelanguage.googleapis.com/v1beta"
        ).rstrip("/")
        url = f"{base}/models/{self._cfg.model}:generateContent"
        payload: dict[str, Any] = {
            "systemInstruction": {"parts": [{"text": STORYLINE_SYSTEM_PROMPT}]},
            "contents": [
                {
                    "role": "user",
                    "parts": [{"text": build_storyline_user_prompt(inp)}],
                }
            ],
            "generationConfig": {
                "temperature": self._cfg.temperature,
                "maxOutputTokens": self._cfg.max_output_tokens,
                "responseMimeType": "application/json",
            },
        }
        try:
            resp = await self._client.post(url, params={"key": api_key}, json=payload)
            resp.raise_for_status()
            candidates = resp.json().get("candidates") or []
            if not candidates:
                return None
            parts = candidates[0].get("content", {}).get("parts") or []
            raw_text = "".join(str(p.get("text") or "") for p in parts)
        except (httpx.HTTPError, httpx.TimeoutException, ValueError) as exc:
            logger.warning("Gemini storyline naming failed (%s): %s", self.name, exc)
            return None
        return parse_storyline_llm_json(
            raw_text,
            member_headlines=inp.member_headlines,
            provider_name=self.name,
            target_language=inp.target_language,
            allowed_proper_names=(*inp.top_people, *inp.country_names),
        )


class AnthropicStorylineProvider(_HttpStorylineProviderBase):
    """Anthropic Claude Messages API provider (`claude-haiku-4-5`)."""

    @property
    def name(self) -> str:
        return f"anthropic:{self._cfg.model}"

    async def generate(self, inp: StorylineNamingInput) -> StorylineNamingOutput | None:
        api_key = self._resolve_api_key("ANTHROPIC_API_KEY")
        if not api_key:
            return None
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
            "system": STORYLINE_SYSTEM_PROMPT,
            "messages": [{"role": "user", "content": build_storyline_user_prompt(inp)}],
        }
        try:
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
        except (httpx.HTTPError, httpx.TimeoutException, ValueError) as exc:
            logger.warning("Anthropic storyline naming failed (%s): %s", self.name, exc)
            return None
        return parse_storyline_llm_json(
            raw_text,
            member_headlines=inp.member_headlines,
            provider_name=self.name,
            target_language=inp.target_language,
            allowed_proper_names=(*inp.top_people, *inp.country_names),
        )


class LlamaCppStorylineProvider:
    """In-process CPU GGUF provider via optional `llama-cpp-python` (zero network hops).

    Works offline with tiny quantized GGUF weights such as `Qwen2.5-0.5B-Instruct-Q4_K_M.gguf`
    (~380 MB) or `Qwen2.5-1.5B-Instruct-Q4_K_M.gguf` (~1.0 GB). Lazily loads the model once
    on first call and runs inference in a worker thread so the asyncio loop stays responsive.
    """

    def __init__(self, config: StorylineLLMConfig) -> None:
        self._cfg = config
        self._llm: Any = None

    @property
    def name(self) -> str:
        return f"llamacpp:{self._cfg.model}"

    @property
    def is_llm(self) -> bool:
        return True

    def _ensure_loaded(self) -> Any:
        if self._llm is not None:
            return self._llm
        if not self._cfg.model_path:
            raise ValueError(
                "CAATCH_STORYLINE_LLM_MODEL_PATH must point to a local .gguf model file."
            )
        if _LlamaCppModel is None:  # pragma: no cover - optional extra
            raise RuntimeError(
                "llama-cpp-python is not installed; install it or use provider='ollama' / 'openai'."
            )
        self._llm = _LlamaCppModel(
            model_path=self._cfg.model_path,
            n_ctx=1024,
            n_threads=self._cfg.cpu_threads,
            verbose=False,
        )
        return self._llm

    def _generate_sync(self, prompt: str) -> str:
        llm = self._ensure_loaded()
        out = llm.create_chat_completion(
            messages=[
                {"role": "system", "content": STORYLINE_SYSTEM_PROMPT},
                {"role": "user", "content": prompt},
            ],
            temperature=self._cfg.temperature,
            max_tokens=self._cfg.max_output_tokens,
            response_format={"type": "json_object"},
        )
        choices = out.get("choices") or []
        if not choices:
            return ""
        return str(choices[0].get("message", {}).get("content") or "")

    async def generate(self, inp: StorylineNamingInput) -> StorylineNamingOutput | None:
        prompt = build_storyline_user_prompt(inp)
        try:
            raw_text = await asyncio.wait_for(
                asyncio.to_thread(self._generate_sync, prompt),
                timeout=self._cfg.timeout_seconds,
            )
        except Exception as exc:  # noqa: BLE001
            logger.warning("llama.cpp storyline naming failed (%s): %s", self.name, exc)
            return None
        return parse_storyline_llm_json(
            raw_text,
            member_headlines=inp.member_headlines,
            provider_name=self.name,
            target_language=inp.target_language,
            allowed_proper_names=(*inp.top_people, *inp.country_names),
        )

    async def aclose(self) -> None:
        self._llm = None


StorylineProviderFactory = Callable[
    [StorylineLLMConfig, httpx.AsyncClient | None], StorylineTitleProvider
]

_STORYLINE_PROVIDER_REGISTRY: dict[str, StorylineProviderFactory] = {
    "heuristic": lambda _cfg, _http: HeuristicStorylineProvider(),
    "none": lambda _cfg, _http: HeuristicStorylineProvider(),
    "ollama": lambda cfg, http: OllamaStorylineProvider(cfg, http_client=http),
    "openai": lambda cfg, http: OpenAICompatStorylineProvider(cfg, http_client=http),
    "gemini": lambda cfg, http: GeminiStorylineProvider(cfg, http_client=http),
    "anthropic": lambda cfg, http: AnthropicStorylineProvider(cfg, http_client=http),
    "llamacpp": lambda cfg, _http: LlamaCppStorylineProvider(cfg),
}


def register_storyline_llm_provider(
    name: str, factory: StorylineProviderFactory
) -> None:
    """Register a custom Storyline title/description LLM provider at runtime."""
    key = name.strip().lower()
    if not key:
        raise ValueError("Provider name cannot be empty")
    _STORYLINE_PROVIDER_REGISTRY[key] = factory


def list_storyline_llm_providers() -> list[str]:
    """Return sorted names of all registered Storyline naming providers."""
    return sorted(_STORYLINE_PROVIDER_REGISTRY.keys())


def build_storyline_llm_provider(
    config: StorylineLLMConfig | None = None,
    *,
    http_client: httpx.AsyncClient | None = None,
) -> StorylineTitleProvider:
    """Instantiate the configured Storyline naming provider from the registry."""
    cfg = config or StorylineLLMConfig.from_env()
    key = cfg.provider.strip().lower()
    factory = _STORYLINE_PROVIDER_REGISTRY.get(key)
    if factory is None:
        supported = ", ".join(list_storyline_llm_providers())
        raise ValueError(
            f"Unknown Storyline LLM provider '{cfg.provider}'. Available: {supported}"
        )
    return factory(cfg, http_client)
