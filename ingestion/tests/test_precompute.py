"""Unit tests for in-ingestion precompute embeddings, MMR ranking, and cross-page grouping."""

import uuid
from datetime import datetime, timedelta

from caatch_ingestion.precompute import (
    _cosine,
    _group_event_mention_rows,
    _rank_events_mmr,
    build_hybrid_embedding,
)


def test_ingestion_hybrid_embedding_aligns_inflected_polish_and_entities() -> None:
    now = datetime(2026, 12, 29, 10, 0, 0)
    tusk_id = uuid.uuid4()
    v1, f1 = build_hybrid_embedding(
        title="Tusk i Sikorski o bezpieczeństwie Europy w Warszawie",
        description="Rozmowy o obronie Polski i NATO.",
        country_code="PL",
        timestamp=now,
        linked_entity_ids=[tusk_id],
    )
    v2, f2 = build_hybrid_embedding(
        title="Spotkanie Tuska i Sikorskiego w Warszawie w sprawie bezpieczeństwa",
        description="Polska i NATO omawiają obronę Europy.",
        country_code="PL",
        timestamp=now + timedelta(hours=2),
        linked_entity_ids=[tusk_id],
    )
    v_other, _ = build_hybrid_embedding(
        title="Local museum opens pottery exhibition in Lisbon",
        description="Culture news.",
        country_code="PT",
        timestamp=now - timedelta(days=20),
        linked_entity_ids=[uuid.uuid4()],
    )
    assert f1 > 0 and f2 > 0
    assert _cosine(v1, v2) > 0.65
    assert _cosine(v1, v_other) < 0.20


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
