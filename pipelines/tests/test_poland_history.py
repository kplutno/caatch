"""Unit tests for the 20-30 year Poland historical timeline & press backfill pipeline."""

from __future__ import annotations

from datetime import date, datetime

from caatch_pipelines.sources.poland_history import (
    _fold_polish_ascii,
    build_polish_inflected_name_pattern,
    parse_gdelt1_poland_tsv,
    parse_year_chronology_wikitext,
    transform_historical_wiki_events,
)
from caatch_pipelines.sources.sejm import SEJM_TERM_DATES, transform_sejm_data


def test_parse_en_year_in_poland_chronology_and_press_citations() -> None:
    wikitext = """
== Incumbents ==
* President: [[Bronisław Komorowski]]

== Events ==
=== May ===
* 24 May – [[Andrzej Duda]] wins the [[2015 Polish presidential election]] defeating [[Bronisław Komorowski]].<ref>{{cite news|url=https://www.reuters.com/article/poland-election-duda|title=Opposition challenger Duda wins Polish presidential election|work=Reuters|date=2015-05-24}}</ref>
=== October ===
* 25 October
** [[Law and Justice]] wins an outright majority in the [[Sejm]] parliamentary elections in [[Warsaw]].<ref>{{cite web|url=https://www.bbc.com/news/world-europe-34631826|title=Poland elections: Law and Justice wins outright majority|publisher=BBC|date=2015-10-25}}</ref>

== Deaths ==
* 10 November – Some non-event line
"""
    events = parse_year_chronology_wikitext(
        2015, wikitext, language="en", wiki_page="2015_in_Poland"
    )
    assert len(events) == 2
    assert events[0].event_date == date(2015, 5, 24)
    assert "Andrzej Duda" in events[0].wiki_titles
    assert "Bronisław Komorowski" in events[0].wiki_titles
    assert len(events[0].citations) == 1
    assert (
        events[0].citations[0].url
        == "https://www.reuters.com/article/poland-election-duda"
    )
    assert events[0].citations[0].publisher == "Reuters"
    assert events[1].event_date == date(2015, 10, 25)
    assert (
        events[1].citations[0].url == "https://www.bbc.com/news/world-europe-34631826"
    )


def test_parse_pl_wikipedia_wydarzenia_w_polsce_unwraps_wayback_and_links_people() -> (
    None
):
    wikitext = """
== Wydarzenia w Polsce ==
=== Styczeń ===
* [[8 stycznia|8]]–[[18 stycznia]] – protesty górników na [[Górny Śląsk|Górnym Śląsku]] wobec rządu [[Ewa Kopacz|Ewy Kopacz]]<ref>{{Cytuj |url = https://web.archive.org/web/20150115120000/http://wiadomosci.onet.pl/slask/strajk-gornikow/1234 |tytuł = Strajk na Śląsku i rozmowy z rządem |opublikowany = Onet.pl |data = 2015-01-12}}</ref>.
* [[25 października]] – [[Prawo i Sprawiedliwość]] wygrywa wybory do [[Sejm Rzeczypospolitej Polskiej|Sejmu]], liderem partii [[Jarosław Kaczyński]].

== Wydarzenia na świecie ==
* [[1 stycznia]] – Something outside Poland
"""
    events = parse_year_chronology_wikitext(
        2015, wikitext, language="pl", wiki_page="2015"
    )
    assert len(events) == 2
    assert events[0].event_date == date(2015, 1, 8)
    assert events[0].end_date == date(2015, 1, 18)
    assert "Ewa Kopacz" in events[0].wiki_titles
    assert (
        events[0].citations[0].url
        == "http://wiadomosci.onet.pl/slask/strajk-gornikow/1234"
    )
    assert events[0].citations[0].publisher == "Onet.pl"
    assert events[1].event_date == date(2015, 10, 25)
    assert "Jarosław Kaczyński" in events[1].wiki_titles

    known = {
        ("person", "ewa kopacz"): "11111111-1111-1111-1111-111111111111",
        ("person", "jaroslaw kaczynski"): "22222222-2222-2222-2222-222222222222",
    }
    ds = transform_historical_wiki_events(events, known_by_name=known)
    ev_rows = ds.entities.filter(ds.entities["entity_type"] == "event")
    pub_rows = ds.entities.filter(ds.entities["entity_type"] == "publication")
    assert ev_rows.height == 2
    assert pub_rows.height == 1
    assert pub_rows["url"][0] == "http://wiadomosci.onet.pl/slask/strajk-gornikow/1234"
    attended = ds.connections.filter(ds.connections["label"] == "ATTENDED")
    assert attended.height == 2
    assert set(attended["source_id"].to_list()) == {
        "11111111-1111-1111-1111-111111111111",
        "22222222-2222-2222-2222-222222222222",
    }


def test_parse_gdelt1_poland_tsv_extracts_press_articles_and_links_polish_people() -> (
    None
):
    cols = [""] * 58
    cols[1] = "20140830"
    cols[6] = "DONALD TUSK"
    cols[7] = "POL"
    cols[16] = "EUROPEAN COUNCIL"
    cols[17] = "EUR"
    cols[26] = "042"
    cols[31] = "42"
    cols[51] = "PL"
    cols[57] = (
        "https://www.bbc.com/news/world-europe-donald-tusk-named-eu-council-president-29000001"
    )
    line_pl = "\t".join(cols)

    # Unrelated US event must be filtered out
    cols_us = [""] * 58
    cols_us[1] = "20140830"
    cols_us[7] = "USA"
    cols_us[31] = "50"
    cols_us[51] = "US"
    cols_us[57] = "https://www.reuters.com/us-budget-debate"
    line_us = "\t".join(cols_us)

    ds = parse_gdelt1_poland_tsv(
        line_pl + "\n" + line_us,
        known_people_by_norm={"donald tusk": "33333333-3333-3333-3333-333333333333"},
        min_mentions=8,
    )
    ev_rows = ds.entities.filter(ds.entities["entity_type"] == "event")
    pub_rows = ds.entities.filter(ds.entities["entity_type"] == "publication")
    assert ev_rows.height == 1
    assert pub_rows.height == 1
    assert "Donald tusk named eu council president" in ev_rows["name"][0]
    attended = ds.connections.filter(ds.connections["label"] == "ATTENDED")
    assert attended.height == 1
    assert attended["source_id"][0] == "33333333-3333-3333-3333-333333333333"


def test_sejm_historical_term_sets_exact_dates_and_synthesizes_clubs() -> None:
    ds = transform_sejm_data(
        mps=[
            {
                "id": 1,
                "firstLastName": "Donald Tusk",
                "club": "PO",
                "districtName": "Gdańsk",
                "voivodeship": "pomorskie",
                "birthDate": "1957-04-22",
                "active": False,
            }
        ],
        clubs=[],  # Historical Sejm terms 5-8 return empty /clubs while MPs carry `club`
        committees=[],
        proceedings=[],
        term=6,
    )
    t_start, t_end = SEJM_TERM_DATES[6]
    assert t_start == datetime(2007, 11, 5)
    assert t_end == datetime(2011, 11, 7)
    member_edges = ds.connections.filter(ds.connections["label"] == "MEMBER_OF")
    assert member_edges.height == 2
    assert all(st == t_start for st in member_edges["start_time"].to_list())
    assert all(et == t_end for et in member_edges["end_time"].to_list())
    org_names = set(
        ds.entities.filter(ds.entities["entity_type"] == "organization")[
            "name"
        ].to_list()
    )
    assert "Civic Platform (Platforma Obywatelska)" in org_names


def test_polish_inflected_name_pattern_matches_declined_polish_cases() -> None:
    tusk = build_polish_inflected_name_pattern("Donald Tusk")
    kacz = build_polish_inflected_name_pattern("Jarosław Kaczyński")
    walesa = build_polish_inflected_name_pattern("Lech Wałęsa")
    assert tusk is not None and kacz is not None and walesa is not None

    assert tusk[1].search(_fold_polish_ascii("zaprzysiężenie rządu Donalda Tuska"))
    assert tusk[1].search(_fold_polish_ascii("exposé Donalda Tuska w Sejmie"))
    assert kacz[1].search(
        _fold_polish_ascii("spotkanie z Jarosławem Kaczyńskim w Warszawie")
    )
    assert not kacz[1].search(_fold_polish_ascii("wizyta Lecha Kaczyńskiego"))
    assert walesa[1].search(_fold_polish_ascii("prezydentura Lecha Wałęsy"))
