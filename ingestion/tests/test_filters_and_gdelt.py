"""Tests for world-capable filters, SPARQL pushdown, geo extraction, and GDELT 2.0."""

import io
import zipfile
from datetime import UTC, datetime

import pytest

from caatch_ingestion.config import GdeltSourceConfig, SparqlDiscoveryConfig
from caatch_ingestion.filters import IngestionFilterConfig
from caatch_ingestion.sources.gdelt import (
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

    # Build matching GKG row (27 columns)
    gkg_cols = [""] * 27
    gkg_cols[4] = "https://example.org/warsaw-nato-summit"
    gkg_cols[12] = "Donald Tusk,45;Mark Rutte,110"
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

    # Donald Tusk must NOT be duplicated as a new entity, but MUST be linked to the event!
    person_names = set(ds.entities_of_type("person")["name"].to_list())
    assert "Donald Tusk" not in person_names
    assert "Mark Rutte" in person_names
    assert existing_tusk_id in set(ds.connections["source_id"].to_list())

    # Slice timestamp generator respects watermark
    slices = generate_slice_timestamps(
        "20261228181500",
        lookback_hours=2.0,
        max_slices=10,
        after_ts="20261228174500",
    )
    assert slices == ["20261228181500", "20261228180000"]
