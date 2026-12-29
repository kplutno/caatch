"""Unit tests for the pluggable Storyline Headline & Summary LLM contract."""

from datetime import datetime

import httpx
import pytest

from caatch_pipelines.storyline_llm import (
    StorylineLLMConfig,
    StorylineNamingInput,
    StorylineNamingOutput,
    build_storyline_llm_provider,
    build_storyline_user_prompt,
    list_storyline_llm_providers,
    parse_storyline_llm_json,
    register_storyline_llm_provider,
    sanitize_and_validate_naming,
)


def test_registry_lists_builtin_and_custom_providers() -> None:
    providers = list_storyline_llm_providers()
    for expected in (
        "anthropic",
        "gemini",
        "heuristic",
        "llamacpp",
        "ollama",
        "openai",
    ):
        assert expected in providers

    class _DummyProvider:
        @property
        def name(self) -> str:
            return "dummy:v1"

        @property
        def is_llm(self) -> bool:
            return True

        async def generate(
            self, inp: StorylineNamingInput
        ) -> StorylineNamingOutput | None:
            _ = inp
            return StorylineNamingOutput(
                title="EU Energy Grid Reform",
                description="European leaders negotiate cross-border electricity reforms.",
                provider=self.name,
            )

        async def aclose(self) -> None:
            return None

    register_storyline_llm_provider("dummy_test", lambda _c, _h: _DummyProvider())
    inst = build_storyline_llm_provider(StorylineLLMConfig(provider="dummy_test"))
    assert inst.name == "dummy:v1"


def test_newsroom_validation_rejects_noise_and_verbatim_copies() -> None:
    headlines = [
        "US strikes Cuba in major military escalation",
        "World leaders condemn US military strikes on Cuba",
        "Cuba defiant as Trump threatens more US attacks",
    ]

    # Verbatim headline copy on 3+ event cluster is rejected
    assert (
        sanitize_and_validate_naming(
            headlines[0],
            "US forces struck targets across Cuba.",
            member_headlines=headlines,
            provider_name="ollama:qwen2.5:0.5b",
        )
        is None
    )

    # Roundup / truncated / single-word outputs are rejected
    assert (
        sanitize_and_validate_naming(
            "Today in Cuba: Roundup",
            None,
            member_headlines=headlines,
            provider_name="ollama:qwen2.5:0.5b",
        )
        is None
    )
    assert (
        sanitize_and_validate_naming(
            "Cuba",
            None,
            member_headlines=headlines,
            provider_name="ollama:qwen2.5:0.5b",
        )
        is None
    )

    # Clean neutral synthetic headline + up to 3 sentences passes and strips outlet/4th sentence
    ok = parse_storyline_llm_json(
        '```json\n{"title": "US-Cuba Military Strikes - Reuters", "description": "US forces launched strikes against Cuban sites, prompting international condemnation. European diplomats called for restraint. Regional allies convened emergency talks. Fourth extra sentence dropped."}\n```',
        member_headlines=headlines,
        provider_name="ollama:qwen2.5:0.5b",
    )
    assert ok is not None
    assert ok.title == "US-Cuba Military Strikes"
    assert ok.description == (
        "US forces launched strikes against Cuban sites, prompting international condemnation. "
        "European diplomats called for restraint. "
        "Regional allies convened emergency talks."
    )
    assert ok.provider == "ollama:qwen2.5:0.5b"

    # Generic cliché template titles are rejected
    assert (
        sanitize_and_validate_naming(
            "Poland Political & Regional Developments",
            "Polish lawmakers met in Warsaw.",
            member_headlines=headlines,
            provider_name="ollama:qwen2.5:1.5b",
        )
        is None
    )

    # Rich 1-2 sentence English titles with native-spelled proper names pass cleanly
    two_sent = sanitize_and_validate_naming(
        "Donald Tusk and Radosław Sikorski pushed for stronger NATO eastern-flank air defenses in Warsaw. Coalition partners also debated border security funding.",
        "Polish leaders urged NATO allies to reinforce eastern air defenses after a drone incursion.",
        member_headlines=headlines,
        provider_name="ollama:qwen2.5:1.5b",
        allowed_proper_names=("Donald Tusk", "Radosław Sikorski", "Poland"),
    )
    assert two_sent is not None
    assert "Radosław Sikorski" in two_sent.title
    assert "border security funding." in two_sent.title

    # Untranslated non-English LLM output is strictly rejected
    assert (
        sanitize_and_validate_naming(
            "Polski rząd debatuje nad nową ustawą o bezpieczeństwie granicznym w Warszawie.",
            None,
            member_headlines=headlines,
            provider_name="ollama:qwen2.5:1.5b",
            allowed_proper_names=("Donald Tusk",),
        )
        is None
    )


@pytest.mark.asyncio
async def test_ollama_cpu_provider_parses_structured_json_and_falls_back_on_error() -> (
    None
):
    sample_input = StorylineNamingInput(
        member_headlines=(
            "Atak USA na Kubę budzi niepokój w Europie",
            "US strikes Cuba in military escalation",
            "European leaders denounce US strikes on Cuba",
        ),
        top_people=("Donald Trump", "Marco Rubio"),
        country_names=("United States", "Cuba", "Poland"),
        event_size="major",
        event_scope="global",
        subevent_count=12,
        earliest=datetime(2026, 12, 28, 12, 0, 0),
    )
    prompt = build_storyline_user_prompt(sample_input)
    assert "Atak USA na Kubę" in prompt
    assert "Donald Trump" in prompt

    def _ok_handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/api/chat"
        return httpx.Response(
            200,
            json={
                "message": {
                    "content": '{"title": "US Military Strikes on Cuba", "description": "US forces carried out military strikes on Cuba, triggering diplomatic condemnation across Europe."}'
                }
            },
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(_ok_handler)) as client:
        prov = build_storyline_llm_provider(
            StorylineLLMConfig(provider="ollama", model="qwen2.5:0.5b"),
            http_client=client,
        )
        out = await prov.generate(sample_input)
        assert out is not None
        assert out.title == "US Military Strikes on Cuba"
        assert "diplomatic condemnation" in (out.description or "")

    def _err_handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(503, text="busy")

    async with httpx.AsyncClient(transport=httpx.MockTransport(_err_handler)) as client:
        prov = build_storyline_llm_provider(
            StorylineLLMConfig(provider="ollama", model="qwen2.5:0.5b"),
            http_client=client,
        )
        assert await prov.generate(sample_input) is None


def test_rich_multi_sentence_description_preserved_and_generic_descriptions_rejected() -> (
    None
):
    rich = sanitize_and_validate_naming(
        "Russian Missile Violation Prompts Emergency NATO Consultations in Finland",
        (
            "Finnish radar tracked a Russian missile crossing into eastern airspace near the border. "
            "Helsinki summoned the Russian ambassador and requested consultations with NATO allies. "
            "Moscow blamed a technical malfunction while Baltic leaders demanded stronger air defenses."
        ),
        member_headlines=("Missile incident in Finland",),
        provider_name="ollama:qwen2.5:1.5b",
    )
    assert rich is not None
    assert rich.description is not None
    assert "Finnish radar" in rich.description
    assert "Moscow blamed a technical malfunction" in rich.description
    assert rich.description.endswith(".")

    generic = sanitize_and_validate_naming(
        "Warsaw Parliament Debates Judicial Reform Bill",
        "12 related events across 2 countries involving Donald Tusk and Andrzej Duda.",
        member_headlines=("Judicial reform bill debated in Warsaw",),
        provider_name="ollama:qwen2.5:1.5b",
    )
    assert generic is not None
    assert generic.description is None
