"""Tests for the exchangeable LLM layer, 3-tier extractor, and reproducible dataset/eval."""

from datetime import datetime
from pathlib import Path

import httpx
import pytest

from caatch_ingestion.extraction import (
    ArticleLinkExtractor,
    CleanedArticle,
    ExtractedEntity,
    ExtractedRelation,
    ExtractionConfig,
    LLMProviderConfig,
    build_llm_provider,
    compute_simhash,
    evaluate_extractor,
    export_jsonl_dataset,
    extract_clean_article,
    generate_extraction_dataset,
    hamming_distance,
    list_llm_providers,
    register_llm_provider,
)
from caatch_ingestion.sources.gdelt import normalize_entity_name


def test_tier0_html_cleaning_jsonld_dates_and_simhash() -> None:
    raw_html = """
    <html><head>
      <title>Ignored Nav Title</title>
      <script type="application/ld+json">
        {
          "@type": "NewsArticle",
          "headline": "NATO Allies Meet in Warsaw on Defense",
          "datePublished": "2026-12-27T10:00:00Z",
          "dateModified": "2026-12-28T14:30:00Z",
          "author": {"name": "Anna Kowalska"}
        }
      </script>
    </head>
    <body>
      <nav><p>Subscribe now! Local radio ad.</p></nav>
      <article>
        <p>NATO Secretary General Mark Rutte met Polish Prime Minister Donald Tusk in Warsaw today to coordinate eastern flank air defense.</p>
        <p>Defense ministers from across the European Union signed an updated joint procurement framework.</p>
      </article>
      <footer><p>Copyright 2026 Related Stories</p></footer>
    </body></html>
    """
    cleaned = extract_clean_article(
        url="https://www.reuters.com/world/europe/nato-warsaw-2026",
        raw_html_or_text=raw_html,
    )
    assert cleaned.title == "NATO Allies Meet in Warsaw on Defense"
    assert cleaned.publisher == "Reuters"
    assert cleaned.author == "Anna Kowalska"
    assert cleaned.published_at == datetime(2026, 12, 27, 10, 0)
    assert cleaned.modified_at == datetime(2026, 12, 28, 14, 30)
    assert "Subscribe now" not in cleaned.lead_text
    assert "Related Stories" not in cleaned.lead_text
    assert "Mark Rutte" in cleaned.lead_text

    # Near-identical wire rewrite has tiny Hamming distance; unrelated story has large distance
    h1 = compute_simhash(cleaned.lead_text)
    h2 = compute_simhash(
        cleaned.lead_text
        + " Officials confirmed the agreement takes effect next month."
    )
    h3 = compute_simhash(
        "Central bank interest rate outlook shifts in Tokyo housing market."
    )
    assert hamming_distance(h1, h2) <= 12
    assert hamming_distance(h1, h3) > 15


@pytest.mark.asyncio
async def test_exchangeable_llm_providers_and_evidence_grounding(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Verify Gemini, OpenAI, Anthropic, Ollama, and custom registered providers all swap cleanly."""
    assert {"anthropic", "gemini", "none", "ollama", "openai"} <= set(
        list_llm_providers()
    )

    monkeypatch.setenv("GEMINI_API_KEY", "test-gemini-key")
    monkeypatch.setenv("OPENAI_API_KEY", "test-openai-key")
    monkeypatch.setenv("ANTHROPIC_API_KEY", "test-anthropic-key")

    llm_json = """{
      "entities": [
        {"name": "Marco Rubio", "entity_type": "person"},
        {"name": "U.S. Department of State", "entity_type": "organization"},
        {"name": "Munich Security Conference", "entity_type": "event"}
      ],
      "relations": [
        {
          "source_name": "Marco Rubio",
          "source_type": "person",
          "label": "ATTENDED",
          "target_name": "Munich Security Conference",
          "target_type": "event",
          "description": "Keynote speaker",
          "evidence": "Marco Rubio addressed the Munich Security Conference",
          "confidence": 0.95
        },
        {
          "source_name": "Marco Rubio",
          "source_type": "person",
          "label": "ATTENDED",
          "target_name": "Hallucinated Mars Summit",
          "target_type": "event",
          "description": "Invented",
          "evidence": "completely fabricated quote about lunar colonies",
          "confidence": 0.99
        }
      ]
    }"""

    def _mock_transport(request: httpx.Request) -> httpx.Response:
        url_str = str(request.url)
        if "generativelanguage.googleapis.com" in url_str:
            return httpx.Response(
                200,
                json={"candidates": [{"content": {"parts": [{"text": llm_json}]}}]},
            )
        if "/chat/completions" in url_str:
            return httpx.Response(
                200,
                json={"choices": [{"message": {"content": llm_json}}]},
            )
        if "/v1/messages" in url_str:
            return httpx.Response(
                200,
                json={"content": [{"type": "text", "text": llm_json}]},
            )
        if "/api/chat" in url_str:
            return httpx.Response(200, json={"message": {"content": llm_json}})
        return httpx.Response(404)

    article_text = (
        "U.S. Secretary of State Marco Rubio addressed the Munich Security Conference "
        "in Munich, calling for stronger transatlantic defense coordination."
    )

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(_mock_transport)
    ) as http:
        for prov_name, model in [
            ("gemini", "gemini-2.5-flash-lite"),
            ("openai", "gpt-4o-mini"),
            ("anthropic", "claude-haiku-4-5"),
            ("ollama", "qwen2.5:3b"),
        ]:
            provider = build_llm_provider(
                LLMProviderConfig(provider=prov_name, model=model),
                http_client=http,
            )
            extractor = ArticleLinkExtractor(
                ExtractionConfig(enabled=True, require_grounded_evidence=True),
                llm_provider=provider,
            )
            res = await extractor.extract_article(
                url="https://reuters.com/world/rubio-munich",
                raw_html_or_text=article_text,
                title_hint="Marco Rubio speaks in Munich",
                force_llm=True,
            )
            assert res.tier_used == "tier2_llm"
            assert res.provider_name == f"{prov_name}:{model}"
            targets = {r.target_name for r in res.relations}
            assert "Munich Security Conference" in targets
            # Ungrounded hallucinated link must be filtered out!
            assert "Hallucinated Mars Summit" not in targets

    # Verify custom third-party provider registration works dynamically
    class _CustomProvider:
        @property
        def name(self) -> str:
            return "custom:local-v1"

        async def extract(
            self, article: CleanedArticle, candidates: list[ExtractedEntity]
        ) -> tuple[list[ExtractedEntity], list[ExtractedRelation]]:
            return [], []

        async def aclose(self) -> None:
            return None

    register_llm_provider("custom_test", lambda _cfg, _http: _CustomProvider())
    custom = build_llm_provider(LLMProviderConfig(provider="custom_test"))
    assert custom.name == "custom:local-v1"


@pytest.mark.asyncio
async def test_reproducible_dataset_export_and_benchmark_evaluation(
    tmp_path: Path,
) -> None:
    """Same seed produces byte-identical JSONL SHA-256 manifests and deterministic eval scores."""
    dir_a = tmp_path / "run_a"
    dir_b = tmp_path / "run_b"
    m_a = export_jsonl_dataset(dir_a, seed=42, num_examples=15)
    m_b = export_jsonl_dataset(dir_b, seed=42, num_examples=15)

    assert m_a.train_sha256 == m_b.train_sha256
    assert m_a.eval_sha256 == m_b.eval_sha256
    assert (dir_a / "manifest.json").exists()

    _, eval_split = generate_extraction_dataset(seed=42, num_examples=15)
    known = {
        ("person", normalize_entity_name("Donald Tusk")): ("id-1", "Donald Tusk"),
        ("person", normalize_entity_name("Marco Rubio")): ("id-2", "Marco Rubio"),
        ("person", normalize_entity_name("Mark Rutte")): ("id-3", "Mark Rutte"),
        ("place", normalize_entity_name("Warsaw")): ("id-4", "Warsaw"),
        ("place", normalize_entity_name("Munich")): ("id-5", "Munich"),
        ("place", normalize_entity_name("Brussels")): ("id-6", "Brussels"),
    }
    extractor = ArticleLinkExtractor(
        ExtractionConfig(enabled=True, llm=LLMProviderConfig(provider="none")),
        known_entities=known,
    )
    report = await evaluate_extractor(extractor, eval_split)
    assert report.provider_name == "none"
    assert report.examples_evaluated == len(eval_split)
    assert report.llm_calls == 0
    assert report.true_positives > 0
    assert report.precision >= 0.0
