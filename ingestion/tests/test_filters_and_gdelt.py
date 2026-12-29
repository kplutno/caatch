"""Tests for world-capable filters, SPARQL pushdown, geo extraction, and GDELT 2.0."""

import io
import zipfile
from datetime import UTC, datetime

import pytest

from caatch_ingestion.config import (
    FetchConfig,
    GdeltSourceConfig,
    SparqlDiscoveryConfig,
)
from caatch_ingestion.filters import IngestionFilterConfig
from caatch_ingestion.sources.base import WikipediaSummary
from caatch_ingestion.sources.gdelt import (
    enrich_gdelt_dataset_bios,
    generate_slice_timestamps,
    normalize_entity_name,
    parse_gdelt_export_csv,
    parse_gdelt_gkg_csv,
    transform_gdelt_rows,
)
from caatch_ingestion.sources.wikidata import build_event_discovery_sparql
from caatch_ingestion.transform import transform_wikidata_snapshot


def _zip_tsv(filename: str, content: str) -> bytes:
    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w", compression=zipfile.ZIP_DEFLATED) as zf:
        zf.writestr(filename, content.encode("utf-8"))
    return buf.getvalue()


def test_filter_scopes_and_custom_extensions() -> None:
    # EU + NATO + US + EUROPE union
    rf = IngestionFilterConfig(
        scopes=["EU", "NATO", "US", "EUROPE"],
        start_year=2020,
        end_year=2026,
    ).resolve()
    assert not rf.is_worldwide
    assert {"PL", "DE", "FR", "US", "GB", "UA", "CA", "TR"} <= rf.country_iso2
    assert "JP" not in rf.country_iso2
    assert "Q36" in rf.country_qids  # Poland
    assert "Q30" in rf.country_qids  # US
    assert "Q458" in rf.organization_qids  # EU
    assert "Q7184" in rf.organization_qids  # NATO

    # WORLD scope is unrestricted and extendable with exclusions
    world = IngestionFilterConfig(scopes=["WORLD"]).resolve()
    assert world.is_worldwide
    assert world.matches_country(iso2="JP")
    assert world.matches_country(iso2="PL")

    # Custom user-defined scopes in YAML
    custom = IngestionFilterConfig(
        scopes=["THREE_SEAS_MINI"],
        custom_scopes={"THREE_SEAS_MINI": ["PL", "LT", "EE"]},
    ).resolve()
    assert custom.country_iso2 == frozenset({"EE", "LT", "PL"})
    assert custom.fingerprint() != rf.fingerprint()

    # Unknown scope gives clear error
    with pytest.raises(ValueError, match="Unknown scope"):
        IngestionFilterConfig(scopes=["NONEXISTENT_BLOC"]).resolve()


def test_sparql_filter_pushdown_country_and_org() -> None:
    cfg = SparqlDiscoveryConfig(enabled=True, start_year=2020, end_year=2026, limit=100)
    q_country = build_event_discovery_sparql(
        cfg,
        event_class="Q1072326",
        country_qids=["Q30", "Q36"],
        start_year=2022,
        end_year=2026,
    )
    assert "VALUES ?country { wd:Q30 wd:Q36 }" in q_country
    assert "?event wdt:P17 ?country ." in q_country
    assert "YEAR(?date) >= 2022 && YEAR(?date) <= 2026" in q_country

    q_org = build_event_discovery_sparql(
        cfg,
        organization_qids=["Q458", "Q7184"],
    )
    assert "VALUES ?org { wd:Q458 wd:Q7184 }" in q_org
    assert "?event wdt:P710|wdt:P664 ?org ." in q_org


def test_wikidata_geo_propagation_city_country_and_coords() -> None:
    raw = {
        "Q270": {
            "id": "Q270",
            "lastrevid": 100,
            "labels": {"en": {"value": "Warsaw"}},
            "descriptions": {"en": {"value": "Capital of Poland"}},
            "claims": {
                "P31": [
                    {
                        "rank": "normal",
                        "mainsnak": {
                            "snaktype": "value",
                            "datavalue": {
                                "type": "wikibase-entityid",
                                "value": {"id": "Q5119"},
                            },
                        },
                    }
                ],
                "P17": [
                    {
                        "rank": "normal",
                        "mainsnak": {
                            "snaktype": "value",
                            "datavalue": {
                                "type": "wikibase-entityid",
                                "value": {"id": "Q36"},
                            },
                        },
                    }
                ],
                "P625": [
                    {
                        "rank": "normal",
                        "mainsnak": {
                            "snaktype": "value",
                            "datavalue": {
                                "type": "globecoordinate",
                                "value": {"latitude": 52.2297, "longitude": 21.0122},
                            },
                        },
                    }
                ],
            },
        },
        "Q999001": {
            "id": "Q999001",
            "lastrevid": 200,
            "labels": {"en": {"value": "Warsaw Security Forum 2025"}},
            "descriptions": {"en": {"value": "Annual European security summit"}},
            "claims": {
                "P31": [
                    {
                        "rank": "normal",
                        "mainsnak": {
                            "snaktype": "value",
                            "datavalue": {
                                "type": "wikibase-entityid",
                                "value": {"id": "Q1072326"},
                            },
                        },
                    }
                ],
                "P276": [
                    {
                        "rank": "normal",
                        "mainsnak": {
                            "snaktype": "value",
                            "datavalue": {
                                "type": "wikibase-entityid",
                                "value": {"id": "Q270"},
                            },
                        },
                    }
                ],
            },
        },
    }

    ds = transform_wikidata_snapshot(raw, fetched_at=datetime(2026, 6, 1, tzinfo=UTC))
    ev = ds.entities.filter(ds.entities["external_id"] == "Q999001").to_dicts()[0]
    assert ev["country_code"] == "PL"
    assert ev["country_name"] == "Poland"
    assert ev["city"] == "Warsaw"
    assert ev["latitude"] == pytest.approx(52.2297)
    assert ev["longitude"] == pytest.approx(21.0122)

    place = ds.entities.filter(ds.entities["external_id"] == "Q270").to_dicts()[0]
    assert place["place_kind"] == "city"
    assert place["city"] == "Warsaw"
    assert place["country_code"] == "PL"


def test_gdelt_parsing_and_cross_source_person_linking() -> None:
    # Build a synthetic 61-column GDELT export row
    cols = [""] * 61
    cols[0] = "1234567890"
    cols[1] = "20261228"
    cols[6] = "POLAND"
    cols[7] = "POL"
    cols[16] = "NATO"
    cols[17] = "USA"
    cols[28] = "04"
    cols[31] = "12"
    cols[52] = "Warsaw, Mazowieckie, Poland"
    cols[53] = "PL"
    cols[56] = "52.2297"
    cols[57] = "21.0122"
    cols[59] = "20261228181500"
    cols[60] = "https://example.org/warsaw-nato-summit"
    export_zip = _zip_tsv("20261228181500.export.CSV", "\t".join(cols) + "\n")

    df = parse_gdelt_export_csv(export_zip)
    assert df.height == 1
    assert df["geo_fips"][0] == "PL"
    assert df["num_mentions"][0] == 12

    # Build matching GKG row (27 columns) including NER place false positives
    gkg_cols = [""] * 27
    gkg_cols[4] = "https://example.org/warsaw-nato-summit"
    gkg_cols[10] = "2#Los Angeles, California, United States#US#USCA#34.05#-118.24#1"
    gkg_cols[12] = "Donald Tusk,45;Los Angeles,70;Atlantic Ocean,95;Mark Rutte,110"
    gkg_cols[14] = "NATO,20;European Union,88"
    gkg_cols[26] = (
        "<PAGE_TITLE>NATO and Polish leaders meet in Warsaw on eastern flank defense</PAGE_TITLE>"
    )
    gkg_zip = _zip_tsv("20261228181500.gkg.csv", "\t".join(gkg_cols) + "\n")
    gkg_map = parse_gdelt_gkg_csv(gkg_zip, {"https://example.org/warsaw-nato-summit"})
    assert "https://example.org/warsaw-nato-summit" in gkg_map

    # Pre-seed Donald Tusk as an existing Wikidata UUID to verify cross-source linking
    existing_tusk_id = "11111111-2222-3333-4444-555555555555"
    row_dict = df.to_dicts()[0]
    row_dict["slice_ts"] = "20261228181500"
    row_dict["parsed_country_code"] = "PL"
    row_dict["parsed_country_name"] = "Poland"
    row_dict["parsed_region"] = "Mazowieckie"
    row_dict["parsed_city"] = "Warsaw"

    ds = transform_gdelt_rows(
        [row_dict],
        gkg_by_url=gkg_map,
        gdelt_cfg=GdeltSourceConfig(enabled=True),
        known_by_name={
            ("person", normalize_entity_name("Donald Tusk")): existing_tusk_id
        },
        fetched_at=datetime(2026, 12, 28, 18, 30, tzinfo=UTC),
    )

    # Event created with headline + Poland/Warsaw geo
    events = ds.entities_of_type("event").to_dicts()
    assert len(events) == 1
    assert "Warsaw" in events[0]["name"]
    assert events[0]["country_code"] == "PL"
    assert events[0]["city"] == "Warsaw"

    # Donald Tusk must NOT be duplicated, and Los Angeles / Atlantic Ocean must be rejected as persons!
    person_names = set(ds.entities_of_type("person")["name"].to_list())
    assert "Donald Tusk" not in person_names
    assert "Los Angeles" not in person_names
    assert "Atlantic Ocean" not in person_names
    assert "Mark Rutte" in person_names
    assert existing_tusk_id in set(ds.connections["source_id"].to_list())

    # No ugly GDELT placeholder boilerplate descriptions on people or organizations
    for row in ds.entities_of_type("person").to_dicts():
        assert row["description"] is None
    for row in ds.entities_of_type("organization").to_dicts():
        assert row["description"] is None

    # Slice timestamp generator respects watermark
    slices = generate_slice_timestamps(
        "20261228181500",
        lookback_hours=2.0,
        max_slices=10,
        after_ts="20261228174500",
    )
    assert slices == ["20261228181500", "20261228180000"]


@pytest.mark.asyncio
async def test_gdelt_wikipedia_bio_enrichment_populates_real_descriptions() -> None:
    """Verify enrich_gdelt_dataset_bios populates Wikipedia bios & provenance on GDELT entities."""
    now = datetime(2026, 12, 28, 18, 30, tzinfo=UTC)
    row_dict: dict[str, object] = {
        "event_id": "987654",
        "sqldate": "20261228",
        "dateadded": "20261228181500",
        "actor1_name": "POLAND",
        "actor2_name": "NATO",
        "event_root_code": "04",
        "num_mentions": 15,
        "geo_lat": 52.23,
        "geo_lon": 21.01,
        "source_url": "https://reuters.com/world/europe/rutte-warsaw",
        "slice_ts": "20261228181500",
        "parsed_country_code": "PL",
        "parsed_country_name": "Poland",
        "parsed_region": "Mazowieckie",
        "parsed_city": "Warsaw",
    }
    gkg_map = {
        "https://reuters.com/world/europe/rutte-warsaw": {
            "v2_locations": "",
            "v2_persons": "Mark Rutte,10",
            "v2_orgs": "NATO,40",
            "extras": "<PAGE_TITLE>Mark Rutte visits Warsaw for NATO talks</PAGE_TITLE>",
        }
    }
    ds = transform_gdelt_rows(
        [row_dict],
        gkg_by_url=gkg_map,
        gdelt_cfg=GdeltSourceConfig(enabled=True),
        fetched_at=now,
    )

    class _FakeWikiClient:
        async def fetch_summaries(
            self, titles: list[str]
        ) -> dict[str, WikipediaSummary]:
            out: dict[str, WikipediaSummary] = {}
            if "Mark Rutte" in titles:
                out["Mark Rutte"] = WikipediaSummary(
                    title="Mark Rutte",
                    extract="Mark Rutte is a Dutch politician who has served as Secretary General of NATO since October 2024.",
                    url="https://en.wikipedia.org/wiki/Mark_Rutte",
                    permalink_url="https://en.wikipedia.org/w/index.php?oldid=999111",
                    revision_id="999111",
                    fetched_at=now,
                )
            return out

    enriched = await enrich_gdelt_dataset_bios(
        ds,
        FetchConfig(enrich_wikipedia=True),
        wikipedia_client=_FakeWikiClient(),  # type: ignore[arg-type]
        fetched_at=now,
    )
    rutte = enriched.entities_of_type("person").to_dicts()[0]
    assert "Secretary General of NATO" in (rutte["description"] or "")
    wiki_sources = enriched.sources.filter(
        enriched.sources["source_name"] == "wikipedia"
    ).to_dicts()
    assert len(wiki_sources) == 1
    assert wiki_sources[0]["target_id"] == rutte["id"]
    assert "oldid=999111" in wiki_sources[0]["url"]


def test_gdelt_rejects_multilingual_countries_and_folds_polish_l() -> None:
    from caatch_ingestion.sources.gdelt import (
        _parse_v2_names,
        is_non_human_wikipedia_extract,
    )

    assert normalize_entity_name("Radosław Sikorski") == "radoslaw sikorski"
    assert normalize_entity_name("Jarosław Kaczyński") == "jaroslaw kaczynski"
    assert (
        normalize_entity_name("Władysław Kosiniak-Kamysz")
        == "wladyslaw kosiniak kamysz"
    )
    assert normalize_entity_name("Szymon Hołownia") == "szymon holownia"

    parsed = _parse_v2_names(
        "Estados Unidos,10;Los Estados Unidos,20;El Nino,30;Andreessen Horowitz,40;"
        "Le Figaro,50;Radosław Sikorski,60;Donald Tusk,70",
        max_items=10,
        is_person=True,
    )
    assert parsed == ["Radosław Sikorski", "Donald Tusk"]

    assert is_non_human_wikipedia_extract(
        "The United States of America (USA) is a country primarily located in North America."
    )
    assert is_non_human_wikipedia_extract(
        "A16Z Capital Management, LLC, doing business as Andreessen Horowitz, is an American privately-held venture capital firm."
    )
    assert not is_non_human_wikipedia_extract(
        "Donald Franciszek Tusk (born 22 April 1957) is a Polish politician who has served as Prime Minister."
    )


def test_gdelt_europe_priority_and_us_share_cap() -> None:
    import polars as pl

    from caatch_ingestion.sources.gdelt import _filter_and_balance_gdelt_events

    rows = []
    # 20 high-mention US events
    for i in range(20):
        rows.append(
            {
                "event_id": f"us-{i}",
                "sqldate": "20261229",
                "actor1_name": "UNITED STATES",
                "actor1_country": "USA",
                "actor2_name": "SENATE",
                "actor2_country": "USA",
                "event_root_code": "04",
                "num_mentions": 15 - (i % 5),
                "geo_fullname": "Washington, District of Columbia, United States",
                "geo_fips": "US",
                "geo_lat": 38.9,
                "geo_lon": -77.0,
                "dateadded": "20261229090000",
                "source_url": f"https://usnews.example/story-{i}",
            }
        )
    # 8 European events with only 1 mention each (below US min_mentions=3)
    for idx, (fips, iso3, url) in enumerate(
        [
            ("PL", "POL", "https://tvn24.pl/story-1"),
            ("PL", "POL", "https://rmf24.pl/story-2"),
            ("GM", "DEU", "https://tagesschau.de/story-3"),
            ("FR", "FRA", "https://lemonde.fr/story-4"),
            ("IT", "ITA", "https://ansa.it/story-5"),
            ("SP", "ESP", "https://elpais.com/story-6"),
            ("NL", "NLD", "https://nos.nl/story-7"),
            ("SW", "SWE", "https://svt.se/story-8"),
        ]
    ):
        rows.append(
            {
                "event_id": f"eu-{idx}",
                "sqldate": "20261229",
                "actor1_name": "LEADER",
                "actor1_country": iso3,
                "actor2_name": "PARLIAMENT",
                "actor2_country": iso3,
                "event_root_code": "04",
                "num_mentions": 1,
                "geo_fullname": f"Capital, {fips}",
                "geo_fips": fips,
                "geo_lat": 50.0,
                "geo_lon": 15.0,
                "dateadded": "20261229090000",
                "source_url": url,
            }
        )

    df = pl.DataFrame(rows)
    resolved = IngestionFilterConfig(scopes=["EU", "US", "EUROPE"]).resolve()
    cfg = GdeltSourceConfig(
        enabled=True,
        max_events=100,
        min_mentions=3,
        europe_min_mentions=1,
        max_us_share=0.20,
        include_translation=True,
    )
    balanced = _filter_and_balance_gdelt_events(df, cfg, resolved, cap=100)
    eu_count = balanced.filter(pl.col("geo_fips") != "US").height
    us_count = balanced.filter(pl.col("geo_fips") == "US").height
    # All 8 European events kept (even with 1 mention), US capped to 20% (2 rows)
    assert eu_count == 8
    assert us_count == 2


def test_gdelt_omits_misleading_mention_count_and_links_real_mentions_csv() -> None:
    import io
    import zipfile

    from caatch_ingestion.sources.gdelt import parse_gdelt_mentions_csv

    buf = io.BytesIO()
    with zipfile.ZipFile(buf, "w") as zf:
        zf.writestr(
            "20261229104500.mentions.CSV",
            (
                "9001\t20261229103000\t20261229104500\t1\ttvn24.pl\thttps://tvn24.pl/polska/summit-1\t1\t10\t20\t30\t1\t100\t500\t0.5\t\t\n"
                "9001\t20261229103000\t20261229104500\t1\trmf24.pl\thttps://rmf24.pl/fakty/summit-2\t1\t10\t20\t30\t1\t100\t500\t0.5\t\t\n"
                "9001\t20261229103000\t20261229104500\t1\tonet.pl\thttps://onet.pl/wiadomosci/summit-3\t1\t10\t20\t30\t1\t100\t500\t0.5\t\t"
            ),
        )

    mentions = parse_gdelt_mentions_csv(buf.getvalue(), {"9001"})
    assert len(mentions["9001"]) == 3

    ds = transform_gdelt_rows(
        [
            {
                "event_id": "9001",
                "sqldate": "20261229",
                "actor1_name": "POLAND",
                "actor1_country": "POL",
                "actor2_name": "EUROPEAN UNION",
                "actor2_country": "BEL",
                "event_root_code": "04",
                "num_mentions": 10,
                "geo_fullname": "Warsaw, Mazowieckie, Poland",
                "geo_fips": "PL",
                "geo_lat": 52.23,
                "geo_lon": 21.01,
                "dateadded": "20261229104500",
                "source_url": "https://tvn24.pl/polska/summit-1",
                "parsed_country_code": "PL",
                "parsed_country_name": "Poland",
                "parsed_region": "Mazowieckie",
                "parsed_city": "Warsaw",
                "slice_ts": "20261229104500",
            }
        ],
        gkg_by_url={
            "https://tvn24.pl/polska/summit-1": {
                "extras": "<PAGE_TITLE>Warsaw hosts EU security talks</PAGE_TITLE>"
            },
            "https://rmf24.pl/fakty/summit-2": {
                "extras": "<PAGE_TITLE>RMF24: Rozmowy o bezpieczeństwie w Warszawie</PAGE_TITLE>"
            },
        },
        gdelt_cfg=GdeltSourceConfig(enabled=True),
        mentions_by_event_id=mentions,
    )

    events = ds.entities_of_type("event").to_dicts()
    assert len(events) == 1
    # Description must NOT include misleading GDELT '10 news mentions' string
    assert "news mentions" not in (events[0]["description"] or "")
    assert events[0]["description"] == "Diplomatic consultation · Warsaw, Poland"

    # All 3 real article URLs from mentions.CSV are linked as Publication -[MENTIONS]-> Event
    pubs = ds.entities_of_type("publication").to_dicts()
    assert len(pubs) == 3
    mention_conns = ds.connections.filter(ds.connections["label"] == "MENTIONS")
    assert mention_conns.height == 3
