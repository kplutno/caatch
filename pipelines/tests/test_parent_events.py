"""Unit tests for the Artificial Storyline pipeline: noise filtering, clustering, synthetic naming & concise summaries."""

from datetime import datetime, timedelta

import numpy as np

from caatch_pipelines.embeddings import (
    DEFAULT_EMBEDDING_MODEL,
    EmbeddingConfig,
    PretrainedMultilingualEmbedder,
    format_embedding_text,
)
from caatch_pipelines.parent_events import (
    build_parent_description,
    classify_event_scope,
    classify_event_size,
    cluster_active_events_to_parents,
    cluster_person_leaf_events_lexical,
    cluster_person_leaf_events_multilingual,
    is_non_event_noise,
    synthesize_storyline_title,
)


def test_event_size_scope_and_noise_filtering() -> None:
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
    assert classify_event_scope(country_codes={"PL"}, cities={"Warsaw"}) == "local"

    # Daily roundups, listicles, and truncated titles are strictly rejected as non-event noise
    assert is_non_event_noise("Today in Italy: A roundup of the latest news on Tuesday")
    assert is_non_event_noise("Top stories of 2026: a big celebration and a retirement")
    assert is_non_event_noise("Truncated headline fragment about Cuba…")
    assert not is_non_event_noise("World leaders condemn US military strikes on Cuba")


def test_storyline_clustering_synthesizes_artificial_title_and_concise_description() -> (
    None
):
    now = datetime(2026, 12, 29, 10, 0, 0)
    cuba_headlines = [
        ("US strikes Cuba in major military escalation", "US"),
        ("World leaders condemn US military strikes on Cuba", "GB"),
        ("Cuba defiant as Trump threatens more US attacks", "US"),
        ("Ed Miliband says UK cannot support US strikes against Cuba", "GB"),
        ("Democrats push war powers measure after Trump strikes on Cuba", "US"),
        ("European leaders denounce US strikes on Cuba", "ES"),
        ("Cuba, l'attacco USA è ingiustificabile: Trump elude il Congresso", "IT"),
        ("Ataque dos EUA a Cuba gera protestos na Europa", "PT"),
        ("Atak USA na Kubę budzi niepokój w stolicach europejskich", "PL"),
        ("Trump faces growing global backlash over Cuba military strike", "US"),
        ("How the United States carried out the military strikes on Cuba", "US"),
    ]
    unrelated_headlines = [
        ("European Central Bank holds interest rates steady in Frankfurt", "DE"),
        ("Today in Italy: A roundup of the latest news on Tuesday", "IT"),
        ("Tokyo rail operator introduces new commuter schedule", "JP"),
    ]

    events = [
        {
            "name": title,
            "country_code": cc,
            "occurred_at": now - timedelta(hours=idx),
            "relevance_score": 20.0 - idx * 0.5,
        }
        for idx, (title, cc) in enumerate([*cuba_headlines, *unrelated_headlines])
    ]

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
    assert all(idx < len(cuba_headlines) for idx in clusters[0])

    members = [events[i] for i in clusters[0]]
    raw_names = {m["name"] for m in members}

    # Artificial Storyline title is synthesized (never verbatim copied from any article headline)
    title = synthesize_storyline_title(
        members,
        top_person_names=["Donald Trump", "Ed Miliband"],
        modal_country_code="US",
        earliest=now,
    )
    assert title not in raw_names
    assert "US" in title and "Cuba" in title
    assert "Military Strikes" in title
    assert len(title) <= 78

    # Concise, simple 1-sentence Storyline description
    desc = build_parent_description(
        size="major",
        scope="global",
        subevent_count=len(members),
        country_count=6,
        top_person_names=["Donald Trump", "Ed Miliband"],
    )
    assert len(desc) <= 155
    assert "Major global storyline" in desc
    assert "across 6 countries" in desc
    assert "Donald Trump and Ed Miliband" in desc


def test_per_person_lexical_storyline_grouping_and_synthetic_titles() -> None:
    now = datetime(2026, 12, 29, 10, 0, 0)
    evs = [
        {
            "name": "Putin admits Russian missile violated Finland airspace",
            "occurred_at": now - timedelta(hours=5),
        },
        {
            "name": "Finland investigates Russian missile airspace incursion",
            "occurred_at": now - timedelta(hours=3),
        },
        {
            "name": "Today in Denmark: A roundup of the latest news on Tuesday",
            "occurred_at": now - timedelta(hours=2),
        },
    ]
    groups = cluster_person_leaf_events_lexical(evs)
    assert len(groups) == 1
    assert groups[0] == [0, 1]

    title = synthesize_storyline_title(
        [evs[0], evs[1]], top_person_names=["Vladimir Putin"], earliest=now
    )
    assert "Russia" in title and "Finland" in title
    assert "Airspace Incursion" in title
    assert title != evs[0]["name"] and title != evs[1]["name"]


def test_multilingual_clusters_never_leak_foreign_stopwords_or_broken_unicode() -> None:
    now = datetime(2026, 12, 29, 10, 0, 0)
    spanish_cluster = [
        {
            "name": "El gobierno de Cuba responde para las medidas del bloqueo",
            "country_code": "CU",
        },
        {
            "name": "Crisis en Cuba para las familias que sufren cortes",
            "country_code": "CU",
        },
        {
            "name": "Debate sobre Cuba del congreso para las sanciones",
            "country_code": "ES",
        },
    ]
    es_title = synthesize_storyline_title(
        spanish_cluster,
        top_person_names=["Pedro Sánchez"],
        modal_country_code="CU",
        earliest=now,
    )
    for bad in ("Del", "Para", "Las", "Que"):
        assert bad not in es_title.split()
    assert "Cuba" in es_title

    turkish_cluster = [
        {
            "name": "Türkiye'de bir son dakika haber açıklaması yapıldı",
            "country_code": "TR",
        },
        {
            "name": "Türkiye'nin dış politika gündeminde yeni gelişme",
            "country_code": "TR",
        },
        {"name": "Türkiye için bir yeni dönem başlangıcı haber", "country_code": "TR"},
    ]
    tr_title = synthesize_storyline_title(
        turkish_cluster,
        top_person_names=["Recep Tayyip Erdogan"],
        modal_country_code="TR",
        earliest=now,
    )
    assert "Rkiye" not in tr_title
    assert "Bir" not in tr_title.split()
    assert "Haber" not in tr_title.split()
    assert "Turkey" in tr_title

    german_cluster = [
        {
            "name": "Debatte in Deutschland über der und auf den Straßen",
            "country_code": "DE",
        },
        {
            "name": "Regierung in Berlin diskutiert mit der und auf den Ländern",
            "country_code": "DE",
        },
        {
            "name": "Germany: Diskussion über der und auf den Haushalt",
            "country_code": "DE",
        },
    ]
    de_title = synthesize_storyline_title(
        german_cluster, modal_country_code="DE", earliest=now
    )
    for bad in ("Der", "Und", "Auf", "Den"):
        assert bad not in de_title.split()
    assert len(de_title.split()) >= 2


def test_cross_lingual_articles_in_european_languages_group_into_same_storyline() -> (
    None
):
    """Polish, German, French, Spanish, Swedish, Serbian, and English Cuba strike articles unify into ONE Storyline."""
    now = datetime(2026, 12, 29, 12, 0, 0)
    multilingual_cuba = [
        (
            "US strikes Cuba in major military escalation",
            "United States launched strikes on Cuba.",
            "US",
        ),
        (
            "World leaders condemn US military strikes on Cuba",
            "Global backlash over US strikes.",
            "GB",
        ),
        (
            'Kaczyński broni decyzji Trumpa. "Likwidacja reżimu jest uzasadniona"',
            "Jarosław Kaczyński skomentował atak USA na Kubę.",
            "PL",
        ),
        (
            "Atak na Kubę oczami Jarosława Kaczyńskiego",
            "Atak USA na Kubę budzi emocje w Polsce.",
            "PL",
        ),
        (
            "Trump ujawnia zdjęcia po ataku na Kubę. Eksperci mają wątpliwości",
            "Nowe informacje po amerykańskim ataku na Kubę.",
            "PL",
        ),
        (
            "Reisewarnung Kuba: Auswärtiges Amt reagiert nach US-Luftangriff",
            "Bundesregierung warnt nach Angriff auf Kuba.",
            "DE",
        ),
        (
            "El gobierno de Cuba condena los ataques militares de Estados Unidos",
            "Reacciones internacionales tras los ataques en Cuba.",
            "ES",
        ),
        (
            "Frappes américaines à Cuba : les dirigeants européens dénoncent l'escalade",
            "Vives réactions en Europe après les frappes à Cuba.",
            "FR",
        ),
        (
            "USA attackerade Kuba – det här vet vi nu",
            "Svenska reaktioner på USA:s attack mot Kuba.",
            "SE",
        ),
        (
            "Uživo Napad SAD na Kubu: sednica SB UN",
            "Međunarodne reakcije na američki napad na Kubu.",
            "RS",
        ),
    ]
    unrelated = [
        (
            "Sławomir Mentzen wyklucza rząd z Tuskiem i krytykuje Kaczyńskiego",
            "Polska polityka krajowa i koalicja.",
            "PL",
        ),
        (
            "Europäische Zentralbank belässt Leitzinsen unverändert in Frankfurt",
            "Geldpolitik der EZB.",
            "DE",
        ),
        (
            "El gobierno de España aprueba nueva ley de vivienda en el Congreso",
            "Debate parlamentario en Madrid.",
            "ES",
        ),
    ]

    events = [
        {
            "id": f"ev-{idx}",
            "name": title,
            "description": desc,
            "country_code": cc,
            "occurred_at": now - timedelta(hours=idx),
        }
        for idx, (title, desc, cc) in enumerate([*multilingual_cuba, *unrelated])
    ]

    embedder = PretrainedMultilingualEmbedder(
        EmbeddingConfig(model_name=DEFAULT_EMBEDDING_MODEL, backend="fastembed")
    )
    texts = [
        format_embedding_text(
            title=e["name"],
            description=e["description"],
            country_code=e["country_code"],
        )
        for e in events
    ]
    vecs = np.asarray(embedder.embed_texts(texts), dtype=np.float32)

    clusters = cluster_active_events_to_parents(events, vecs, min_subevents=3)
    assert len(clusters) == 1, (
        f"Expected 1 unified cross-lingual Storyline, got {clusters}"
    )
    cuba_cluster = set(clusters[0])
    # All 10 multilingual Cuba articles (including Polish, German, French, Spanish, Swedish, Serbian, English) merge!
    for i in range(len(multilingual_cuba)):
        assert i in cuba_cluster, (
            f"Missed cross-lingual article {i}: {events[i]['name']}"
        )
    # None of the unrelated Polish/German/Spanish articles leak into the Cuba Storyline!
    for j in range(len(multilingual_cuba), len(events)):
        assert j not in cuba_cluster, f"Unrelated article leaked: {events[j]['name']}"

    # Tier B multilingual person grouping also unites Polish + English + German articles on the same story
    person_evs = [
        {
            "id": "p-pl",
            "name": "Tusk przedstawił dowody na rosyjskie pochodzenie drona w Polsce",
            "country_code": "PL",
            "occurred_at": now - timedelta(hours=2),
        },
        {
            "id": "p-en",
            "name": "Donald Tusk presents evidence that drone crashing in Poland was Russian",
            "country_code": "GB",
            "occurred_at": now - timedelta(hours=1),
        },
        {
            "id": "p-de",
            "name": "Polens Regierungschef Tusk legt Beweise zu russischer Drohne vor",
            "country_code": "DE",
            "occurred_at": now - timedelta(hours=3),
        },
        {
            "id": "p-other",
            "name": "Warsaw marathon attracts record number of runners",
            "country_code": "PL",
            "occurred_at": now - timedelta(hours=2),
        },
    ]
    p_vecs_raw = embedder.embed_texts(
        [format_embedding_text(title=e["name"]) for e in person_evs]
    )
    p_vecs = {
        e["id"]: np.asarray(v, dtype=np.float32)
        for e, v in zip(person_evs, p_vecs_raw, strict=True)
    }
    p_groups = cluster_person_leaf_events_multilingual(person_evs, p_vecs)
    grouped_sets = [set(g) for g in p_groups]
    assert {0, 1, 2} in grouped_sets
    assert {3} in grouped_sets
