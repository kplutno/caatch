"""Unit tests for Parent Event clustering, event size/scope classification, and medoid naming."""

from datetime import datetime, timedelta

import numpy as np

from caatch_ingestion.embeddings import (
    DEFAULT_EMBEDDING_MODEL,
    EmbeddingConfig,
    PretrainedMultilingualEmbedder,
    format_embedding_text,
)
from caatch_ingestion.parent_events import (
    build_parent_description,
    classify_event_scope,
    classify_event_size,
    cluster_active_events_to_parents,
    select_parent_medoid_title,
)


def test_event_size_and_scope_classification() -> None:
    assert classify_event_size(subevent_count=12, mention_count=15) == "major"
    assert classify_event_size(subevent_count=0, mention_count=40) == "major"
    assert classify_event_size(subevent_count=5, mention_count=8) == "medium"
    assert classify_event_size(subevent_count=0, mention_count=12) == "medium"
    assert classify_event_size(subevent_count=0, mention_count=3) == "minor"

    assert (
        classify_event_scope(country_codes={"US", "GB", "FR", "PL"}, cities=set())
        == "global"
    )
    assert (
        classify_event_scope(country_codes={"US", "CU", "DE"}, cities=set()) == "global"
    )
    assert (
        classify_event_scope(country_codes={"PL", "DE"}, cities=set())
        == "international"
    )
    assert classify_event_scope(country_codes={"PL"}, cities=set()) == "national"
    assert (
        classify_event_scope(country_codes={"PL"}, cities={"Warsaw", "Krakow"})
        == "national"
    )
    assert classify_event_scope(country_codes={"PL"}, cities={"Warsaw"}) == "local"


def test_cluster_active_events_groups_multilingual_macro_story_into_single_parent() -> (
    None
):
    now = datetime(2026, 12, 29, 10, 0, 0)
    cuba_headlines = [
        ("US strikes Cuba in major military escalation", "US"),
        ("World leaders condemn US military strikes on Cuba", "GB"),
        ("Cuba defiant as Trump threatens more US attacks", "US"),
        ("Ed Miliband says UK cannot support US strikes against Cuba", "GB"),
        ("Democrats push war powers measure after Trump strikes on Cuba", "US"),
        ("Roundup: European leaders denounce US strikes on Cuba", "ES"),
        ("Cuba, l'attacco USA è ingiustificabile: Trump elude il Congresso", "IT"),
        ("Ataque dos EUA a Cuba gera protestos na Europa", "PT"),
        ("Atak USA na Kubę budzi niepokój w stolicach europejskich", "PL"),
        ("Trump faces growing global backlash over Cuba military strike", "US"),
        ("How the United States carried out the military strikes on Cuba", "US"),
    ]
    unrelated_headlines = [
        ("European Central Bank holds interest rates steady in Frankfurt", "DE"),
        ("Local pottery exhibition opens at Lisbon museum", "PT"),
        ("Tokyo rail operator introduces new commuter schedule", "JP"),
    ]

    events = []
    for idx, (title, cc) in enumerate(cuba_headlines):
        events.append(
            {
                "name": title,
                "country_code": cc,
                "occurred_at": now - timedelta(hours=idx),
                "relevance_score": 20.0 - idx * 0.5,
            }
        )
    for idx, (title, cc) in enumerate(unrelated_headlines):
        events.append(
            {
                "name": title,
                "country_code": cc,
                "occurred_at": now - timedelta(hours=idx),
                "relevance_score": 10.0,
            }
        )

    embedder = PretrainedMultilingualEmbedder(
        EmbeddingConfig(model_name=DEFAULT_EMBEDDING_MODEL, backend="fastembed")
    )
    texts = [
        format_embedding_text(title=e["name"], country_code=e["country_code"])
        for e in events
    ]
    vecs = np.asarray(embedder.embed_texts(texts), dtype=np.float32)

    clusters = cluster_active_events_to_parents(
        events,
        vecs,
        min_subevents=10,
        similarity_threshold=0.64,
        centroid_merge_threshold=0.60,
    )
    assert len(clusters) == 1
    assert len(clusters[0]) >= 10
    # Unrelated events (indices 11, 12, 13) must NOT be pulled into the Cuba parent cluster
    assert all(idx < len(cuba_headlines) for idx in clusters[0])

    # Medoid title selection avoids truncated strings and picks a clean readable headline
    members = [events[i] for i in clusters[0]]
    members_with_trunc = [
        *members,
        {"name": "Truncated breaking fragment about Cuba…", "relevance_score": 99.0},
    ]
    sims = [0.85] * len(members) + [0.99]
    chosen = select_parent_medoid_title(members_with_trunc, sims)
    assert not chosen.endswith("…")
    assert "cuba" in chosen.lower()

    desc = build_parent_description(
        size="major",
        scope="global",
        subevent_count=len(members),
        country_count=6,
        top_person_names=["Donald Trump", "Ed Miliband"],
    )
    assert "Major global event" in desc
    assert "across 6 countries" in desc
    assert "Donald Trump and Ed Miliband" in desc
