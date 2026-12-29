"""Tests for locale-ready Storyline title unification (English default + extensible locales)."""

import json
from datetime import datetime

from caatch_pipelines.parent_events import (
    build_parent_description,
    build_storyline_i18n_json,
    synthesize_storyline_title,
)
from caatch_pipelines.storyline_i18n import is_likely_english
from caatch_pipelines.storyline_llm import build_storyline_system_prompt


def test_storyline_titles_unify_foreign_single_and_multi_events_to_english_and_localize() -> (
    None
):
    # 1. Polish single-event headlines must NEVER stay raw Polish when target_language='en'
    pl_nurses = [
        {
            "name": "1000 uwag, pielęgniarki apelują do Tuska. Ostrzegają przed skutkami",
            "description": "Pielęgniarki apelują do premiera o zmiany w ochronie zdrowia.",
            "country_code": "PL",
        }
    ]
    title_en = synthesize_storyline_title(
        pl_nurses,
        top_person_names=["Donald Tusk"],
        modal_country_code="PL",
        target_language="en",
    )
    assert is_likely_english(title_en), f"Expected English title, got {title_en!r}"
    assert "Poland" in title_en
    assert "Donald Tusk" in title_en
    assert "Healthcare" in title_en

    desc_en = build_parent_description(
        size="minor",
        scope="national",
        subevent_count=1,
        country_count=1,
        top_person_names=["Donald Tusk"],
        modal_country_name="Poland",
        single_event_description=pl_nurses[0]["description"],
        target_language="en",
    )
    assert is_likely_english(desc_en), f"Expected English description, got {desc_en!r}"
    assert "Pielęgniarki" not in desc_en

    # 2. Polish diplomatic headline -> clean English + valid Polish translation in i18n_json
    pl_vatican = [
        {
            "name": 'Szymon Hołownia ambasadorem Watykan? "Dogadałem się z Karolem Nawrockim"',
            "country_code": "PL",
        }
    ]
    t_en = synthesize_storyline_title(
        pl_vatican,
        top_person_names=["Szymon Hołownia"],
        modal_country_code="PL",
        target_language="en",
    )
    assert "ambasadorem" not in t_en.lower()
    assert "Foreign Affairs" in t_en

    i18n = json.loads(
        build_storyline_i18n_json(
            pl_vatican,
            size="minor",
            scope="national",
            country_count=1,
            top_person_names=["Szymon Hołownia"],
            modal_country_code="PL",
            modal_country_name="Poland",
            primary_language="en",
            primary_title=t_en,
            primary_description="Recorded national event in Poland involving Szymon Hołownia.",
        )
    )
    assert "en" in i18n and "pl" in i18n
    assert i18n["en"]["name"] == t_en
    assert "Polska" in i18n["pl"]["name"]
    assert "Sprawy zagraniczne" in i18n["pl"]["name"]

    # 3. Albanian & Slovenian multi-event clusters must NEVER leak untranslated words
    al_cluster = [
        {"name": "Rama qeveria amerikanë takon ministrat", "country_code": "AL"},
        {"name": "Qeveria amerikanë dhe Rama në Tiranë", "country_code": "AL"},
        {"name": "Rama qeveria amerikanë deklaratë e re", "country_code": "AL"},
    ]
    al_title = synthesize_storyline_title(
        al_cluster, modal_country_code="AL", target_language="en"
    )
    assert "Qeveria" not in al_title
    assert "Amerikanë" not in al_title
    assert "Albania" in al_title

    si_cluster = [
        {"name": "Ponoči zagorela hiša v Ljubljani", "country_code": "SI"},
        {"name": "Ponoči zagorela hiša, gasilci na delu", "country_code": "SI"},
        {"name": "Zagorela hiša ponoči brez poškodovanih", "country_code": "SI"},
    ]
    si_title = synthesize_storyline_title(
        si_cluster, modal_country_code="SI", target_language="en"
    )
    assert "Zagorela" not in si_title
    assert "Slovenia" in si_title
    assert "Fire & Emergency" in si_title

    # 4. Clean English single-event headline stays crisp English
    en_single = [
        {
            "name": "US Senate passes bipartisan border security bill — Reuters",
            "country_code": "US",
        }
    ]
    en_title = synthesize_storyline_title(
        en_single, modal_country_code="US", earliest=datetime(2026, 12, 28)
    )
    assert en_title == "US Senate passes bipartisan border security bill"

    # 5. LLM prompt dynamically reflects target language
    assert "factual English" in build_storyline_system_prompt("en")
    assert "factual Polish" in build_storyline_system_prompt("pl")
