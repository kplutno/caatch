"""Unit tests for in-ingestion pretrained multilingual embeddings, MMR ranking, and cross-page grouping."""

import math
import uuid
from datetime import datetime, timedelta

import httpx
import pytest

from caatch_pipelines.embeddings import (
    DEFAULT_EMBEDDING_DIM,
    DEFAULT_EMBEDDING_MODEL,
    EmbeddingConfig,
    EmbeddingProvider,
    OpenAICompatEmbeddingProvider,
    PretrainedMultilingualEmbedder,
    create_embedding_provider,
    derive_model_version_slug,
    format_embedding_text,
    list_embedding_providers,
    register_embedding_provider,
)
from caatch_pipelines.precompute import (
    PUB_VECTOR_DIM,
    _cosine,
    _group_event_mention_rows,
    _partition_person_feed_candidates,
    _pub_event_score,
    _rank_events_mmr,
    build_pretrained_embedding,
)


def test_exchangeable_embedding_providers_registry_and_version_tags() -> None:
    """Embedding backend/model can be swapped cleanly without changing pipeline code."""
    providers = list_embedding_providers()
    assert {"fastembed", "openai_compat", "hash"}.issubset(set(providers))

    # 1. Auto-derived version tags distinguish models so upgrades trigger clean re-embedding
    assert (
        derive_model_version_slug("fastembed", DEFAULT_EMBEDDING_MODEL)
        == "paraphrase_minilm_v1"
    )
    assert (
        derive_model_version_slug("openai_compat", "text-embedding-3-large")
        == "openai_compat_text_embedding_3_large"
    )

    # 2. Hash fallback provider
    hash_p = create_embedding_provider(
        EmbeddingConfig(backend="hash", model_name="hash-test", dim_override=64)
    )
    assert isinstance(hash_p, EmbeddingProvider)
    h_vecs = hash_p.embed_texts(["Warsaw NATO summit", "Warsaw NATO summit"])
    assert len(h_vecs[0]) == 64
    assert _cosine(h_vecs[0], h_vecs[1]) > 0.99
    assert hash_p.pub_vector_version == "pub_hash_hash_test"

    # 3. OpenAI-compatible remote HTTP provider (vLLM / TEI / OpenAI / Gemini / Ollama)
    def _mock_handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path.endswith("/embeddings")
        assert request.headers.get("authorization") == "Bearer test-secret"
        return httpx.Response(
            200,
            json={
                "data": [
                    {"index": 1, "embedding": [0.0, 3.0, 4.0]},
                    {"index": 0, "embedding": [3.0, 4.0, 0.0]},
                ]
            },
        )

    transport = httpx.MockTransport(_mock_handler)
    with httpx.Client(transport=transport) as client:
        remote_p = OpenAICompatEmbeddingProvider(
            EmbeddingConfig(
                backend="openai_compat",
                model_name="text-embedding-3-small",
                api_base="https://embed.example.com/v1",
                api_key="test-secret",
            ),
            http_client=client,
        )
        r_vecs = remote_p.embed_texts(["First", "Second"])
        assert len(r_vecs) == 2
        assert remote_p.dim == 3
        assert abs(r_vecs[0][0] - 0.6) < 1e-4
        assert abs(r_vecs[1][2] - 0.8) < 1e-4
        assert remote_p.pub_vector_version == "pub_openai_compat_text_embedding_3_small"

    # 4. Custom provider registration works without modifying precompute code
    class _DummyCustomProvider:
        backend = "custom_test"
        model_name = "my-custom-v2"
        dim = 4
        pub_vector_version = "pub_custom_test_v2"
        event_vector_version = "event_custom_test_v2"

        def warm_up(self) -> int:
            return 4

        def embed_texts(self, texts, *, batch_size=None):  # type: ignore[no-untyped-def]
            return [[0.5, 0.5, 0.5, 0.5] for _ in texts]

        def embed_one(self, text: str) -> list[float]:
            return [0.5, 0.5, 0.5, 0.5]

    register_embedding_provider("custom_test", lambda _cfg: _DummyCustomProvider())
    custom_p = create_embedding_provider(
        EmbeddingConfig(backend="custom_test", model_name="my-custom-v2")
    )
    assert custom_p.embed_one("hello") == [0.5, 0.5, 0.5, 0.5]
    assert custom_p.pub_vector_version == "pub_custom_test_v2"

    with pytest.raises(ValueError, match="Unknown embedding backend"):
        create_embedding_provider(EmbeddingConfig(backend="nonexistent_backend"))


def test_pretrained_multilingual_embedding_aligns_cross_lingual_news() -> None:
    """Real pretrained ONNX model aligns Polish, English, and German coverage of the same story."""
    embedder = PretrainedMultilingualEmbedder(
        EmbeddingConfig(model_name=DEFAULT_EMBEDDING_MODEL, backend="fastembed")
    )
    texts = [
        format_embedding_text(
            title="Tusk i Sikorski rozmawiają o bezpieczeństwie NATO w Warszawie",
            description="Premier Polski i szef MSZ omawiają obronę wschodniej flanki.",
            country_code="PL",
        ),
        format_embedding_text(
            title="Polish PM Donald Tusk and FM Sikorski discuss NATO eastern flank defense in Warsaw",
            description="Talks focus on European security and alliance deterrence.",
            country_code="PL",
        ),
        format_embedding_text(
            title="Polens Regierungschef Tusk spricht in Warschau über NATO-Verteidigung",
            description="Gespräche zur europäischen Sicherheit.",
            country_code="DE",
        ),
        format_embedding_text(
            title="Local museum opens ancient pottery exhibition in Lisbon",
            description="Culture news featuring ceramic artifacts.",
            country_code="PT",
        ),
    ]
    vecs = embedder.embed_texts(texts)
    assert len(vecs) == 4
    assert all(len(v) == DEFAULT_EMBEDDING_DIM == PUB_VECTOR_DIM == 384 for v in vecs)
    # Unit-normalized vectors
    for v in vecs:
        assert abs(math.sqrt(sum(x * x for x in v)) - 1.0) < 1e-3

    # Cross-lingual PL <-> EN and PL <-> DE same story align strongly
    assert _cosine(vecs[0], vecs[1]) > 0.80
    assert _cosine(vecs[0], vecs[2]) > 0.72
    # Unrelated cultural story stays clearly separated
    assert _cosine(vecs[0], vecs[3]) < 0.30

    # Single-document helper also produces 384-dim vectors
    v_single, tok_cnt = build_pretrained_embedding(
        title="EU leaders meet in Brussels on defense spending",
        description="Joint summit on European defense.",
        country_code="BE",
        embedder=embedder,
    )
    assert len(v_single) == 384
    assert tok_cnt >= 5


def test_pub_event_score_handles_cross_lingual_and_entity_overlap() -> None:
    now = datetime(2026, 12, 29, 10, 0, 0)
    tusk_id = uuid.uuid4()
    # Cross-lingual pure semantic match (no shared entities yet) passes high threshold
    pure_semantic = _pub_event_score(
        cos_sim=0.86,
        pub_entities=set(),
        event_entities=set(),
        pub_time=now,
        event_time=now + timedelta(hours=3),
    )
    assert pure_semantic >= 0.80

    # Low semantic similarity without shared entities is rejected
    weak_semantic = _pub_event_score(
        cos_sim=0.58,
        pub_entities=set(),
        event_entities=set(),
        pub_time=now,
        event_time=now + timedelta(hours=1),
    )
    assert weak_semantic == 0.0

    # Shared entity boosts moderate cosine cleanly
    with_entity = _pub_event_score(
        cos_sim=0.62,
        pub_entities={tusk_id},
        event_entities={tusk_id},
        pub_time=now,
        event_time=now + timedelta(hours=4),
    )
    assert with_entity >= 0.70

    # Outside time horizon is always vetoed
    stale = _pub_event_score(
        cos_sim=0.95,
        pub_entities={tusk_id},
        event_entities={tusk_id},
        pub_time=now,
        event_time=now - timedelta(days=10),
    )
    assert stale == 0.0


def test_ingestion_mmr_ranking_and_cross_page_article_grouping() -> None:
    now = datetime(2026, 12, 29, 10, 0, 0)
    ev1 = {
        "id": uuid.uuid4(),
        "label": "ATTENDED",
        "counterpart_id": uuid.uuid4(),
        "counterpart_name": "EU Defense Council Summit in Warsaw with NATO allies",
        "counterpart_type": "event",
        "counterpart_occurred_at": now - timedelta(hours=2),
        "effective_at": now - timedelta(hours=2),
        "freshness": 0.92,
        "weight": 5.0,
    }
    ev_dup = {
        "id": uuid.uuid4(),
        "label": "ATTENDED",
        "counterpart_id": uuid.uuid4(),
        "counterpart_name": "EU Defense Council Summit in Warsaw with NATO partners",
        "counterpart_type": "event",
        "counterpart_occurred_at": now - timedelta(hours=1),
        "effective_at": now - timedelta(hours=1),
        "freshness": 0.93,
        "weight": 4.9,
    }
    ev_distinct = {
        "id": uuid.uuid4(),
        "label": "ATTENDED",
        "counterpart_id": uuid.uuid4(),
        "counterpart_name": "Sejm adopts 2027 national energy grid modernization act",
        "counterpart_type": "event",
        "counterpart_occurred_at": now - timedelta(hours=16),
        "effective_at": now - timedelta(hours=16),
        "freshness": 0.74,
        "weight": 4.0,
    }
    ranked = _rank_events_mmr([ev_dup, ev_distinct, ev1])
    # Distinct event promoted ahead of near-duplicate summit copy
    assert ranked[1][0]["id"] == ev_distinct["id"]
    assert ranked[0][1] > ranked[1][1] > ranked[2][1]

    # Cross-page syndicated grouping
    m_reuters = {
        "id": uuid.uuid4(),
        "label": "MENTIONS",
        "counterpart_id": uuid.uuid4(),
        "counterpart_name": "EU leaders adopt security pact in Warsaw | Reuters",
        "counterpart_type": "publication",
        "counterpart_publisher": "Reuters",
        "counterpart_url": "https://reuters.com/warsaw-pact",
        "counterpart_published_at": now,
        "effective_at": now,
        "freshness": 0.9,
        "weight": 1.4,
    }
    m_onet = {
        "id": uuid.uuid4(),
        "label": "MENTIONS",
        "counterpart_id": uuid.uuid4(),
        "counterpart_name": "PILNE: EU leaders adopt security pact in Warsaw - Onet",
        "counterpart_type": "publication",
        "counterpart_publisher": "Onet",
        "counterpart_url": "https://onet.pl/warsaw-pact?utm_source=rss",
        "counterpart_published_at": now + timedelta(minutes=10),
        "effective_at": now + timedelta(minutes=10),
        "freshness": 0.9,
        "weight": 1.0,
    }
    grouped = _group_event_mention_rows([m_onet, m_reuters])
    assert len(grouped) == 1
    assert grouped[0]["counterpart_publisher"] == "Reuters"
    assert grouped[0]["article_copies_count"] == 2
    assert grouped[0]["also_published_on"][0]["publisher"] == "Onet"


def test_person_feed_partition_blocks_empty_zombies_and_raw_foreign_headlines() -> None:
    """Person feed projection drops empty zombies, prefers active Storylines, and blocks raw foreign leaks."""
    active_story = {
        "id": uuid.uuid4(),
        "counterpart_id": uuid.uuid4(),
        "counterpart_name": "Poland Parliamentary & Legal Developments",
        "counterpart_is_parent_event": True,
        "counterpart_subevent_count": 14,
        "counterpart_parent_event_id": None,
    }
    empty_zombie = {
        "id": uuid.uuid4(),
        "counterpart_id": uuid.uuid4(),
        "counterpart_name": "Liveblog Ukrainekrieg",
        "counterpart_is_parent_event": True,
        "counterpart_subevent_count": 0,
        "counterpart_parent_event_id": None,
    }
    raw_polish = {
        "id": uuid.uuid4(),
        "counterpart_id": uuid.uuid4(),
        "counterpart_name": "Spór w rządzie ws. bazy? Tusk postawił sprawę jasno",
        "counterpart_is_parent_event": False,
        "counterpart_subevent_count": 0,
        "counterpart_parent_event_id": None,
    }
    raw_english = {
        "id": uuid.uuid4(),
        "counterpart_id": uuid.uuid4(),
        "counterpart_name": "Warsaw calls for stronger NATO eastern flank defences",
        "counterpart_is_parent_event": False,
        "counterpart_subevent_count": 0,
        "counterpart_parent_event_id": None,
    }

    # Case 1: When active Storylines exist, return ONLY active Storylines (zero empty zombies, zero raw leaks)
    primary, suppressed = _partition_person_feed_candidates(
        [empty_zombie, raw_polish, raw_english, active_story]
    )
    assert [c["counterpart_id"] for c in primary] == [active_story["counterpart_id"]]
    assert empty_zombie["counterpart_id"] not in {c["counterpart_id"] for c in primary}
    assert len(suppressed) == 2

    # Case 2: When no Storylines exist yet, drop empty zombies & raw non-English events, keeping only English raw
    primary2, suppressed2 = _partition_person_feed_candidates(
        [empty_zombie, raw_polish, raw_english]
    )
    assert [c["counterpart_id"] for c in primary2] == [raw_english["counterpart_id"]]
    assert [c["counterpart_id"] for c in suppressed2] == [raw_polish["counterpart_id"]]
