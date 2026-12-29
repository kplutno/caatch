"""Unit tests for embedding-based duplicate person candidate scoring & anti-false-positive vetoes."""

from datetime import datetime

from caatch_ingestion.duplicate_candidates import (
    _fold_person_name,
    score_candidate_pair_dict,
)


def test_duplicate_person_scoring_catches_multilingual_variants_and_blocks_false_positives() -> (
    None
):
    # 1. Polish diacritic / nickname variant with high description embedding cosine -> strong match
    p_a = {
        "name": "Radosław Sikorski",
        "description": "Polish politician and diplomat serving as Minister of Foreign Affairs of Poland since 2023.",
        "country_code": "PL",
        "external_id": "Q317024",
        "occurred_at": datetime(1963, 2, 23),
    }
    p_b = {
        "name": "Radek Sikorski",
        "description": "Minister of Foreign Affairs of Poland, Polish diplomat and politician.",
        "country_code": "PL",
        "external_id": "gdelt_person:radek_sikorski",
        "occurred_at": None,
    }
    score, name_sim, reasons = score_candidate_pair_dict(
        p_a,
        p_b,
        norm_a=_fold_person_name(p_a["name"]),
        norm_b=_fold_person_name(p_b["name"]),
        desc_sim=0.92,
        shared_neighbors=4,
    )
    assert score >= 0.80
    assert name_sim >= 0.70
    assert any("Description embedding" in r for r in reasons)
    assert any("4 shared links" in r for r in reasons)

    # 2. Conflicting birth years (>2 yrs apart) -> hard veto even with identical names & bios
    father = {
        "name": "George Bush",
        "description": "American politician and President of the United States from Texas.",
        "country_code": "US",
        "external_id": "Q23505",
        "occurred_at": datetime(1924, 6, 12),
    }
    son = {
        "name": "George Bush",
        "description": "American politician and President of the United States from Texas.",
        "country_code": "US",
        "external_id": "Q207",
        "occurred_at": datetime(1946, 7, 6),
    }
    v_score, _, _ = score_candidate_pair_dict(
        father,
        son,
        norm_a=_fold_person_name(father["name"]),
        norm_b=_fold_person_name(son["name"]),
        desc_sim=0.98,
        shared_neighbors=10,
    )
    assert v_score == 0.0

    # 3. Short generic bios ("Polish politician") for unrelated names -> vetoed
    u1 = {
        "name": "Jan Kowalski",
        "description": "Polish politician and MP.",
        "country_code": "PL",
        "external_id": None,
        "occurred_at": None,
    }
    u2 = {
        "name": "Marek Zieliński",
        "description": "Polish politician and MP.",
        "country_code": "PL",
        "external_id": None,
        "occurred_at": None,
    }
    g_score, _, _ = score_candidate_pair_dict(
        u1,
        u2,
        norm_a=_fold_person_name(u1["name"]),
        norm_b=_fold_person_name(u2["name"]),
        desc_sim=0.99,
        shared_neighbors=0,
    )
    assert g_score == 0.0
