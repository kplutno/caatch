"""Polars LazyFrame-based transformation from raw Wikidata/Wikipedia to Caatch tables."""

import re
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any
from urllib.parse import quote

import polars as pl

from caatch_ingestion.geo import resolve_country
from caatch_ingestion.ids import (
    connection_uuid,
    content_hash,
    entity_uuid,
    source_uuid,
)
from caatch_ingestion.schemas import (
    CATALOG_SCHEMA,
    CONNECTION_SCHEMA,
    ENTITY_SCHEMA,
    ENTITY_TYPES,
    SOURCE_SCHEMA,
    TEMPORAL_LABELS,
    empty_frame,
    is_allowed_connection,
)
from caatch_ingestion.sources.base import WikipediaSummary
from caatch_ingestion.sources.wikidata import extract_claim_qids

# Direct Wikidata P31 (instance of) QIDs mapped to Caatch entity types.
PERSON_P31: set[str] = {"Q5"}

EVENT_P31: set[str] = {
    "Q11905543",  # occurrence
    "Q13418847",  # historical event
    "Q131569",  # treaty
    "Q625298",  # peace treaty
    "Q3001412",  # bilateral treaty
    "Q1072326",  # summit
    "Q2020153",  # diplomatic conference
    "Q1348955",  # international conference
    "Q1210945",  # armistice
    "Q198",  # war
    "Q178561",  # battle
    "Q180684",  # conflict
    "Q10931",  # revolution
    "Q124734",  # rebellion
    "Q40231",  # election
    "Q15283424",  # parliamentary election
    "Q858439",  # presidential election
    "Q1128324",  # European Parliament election
    "Q43109",  # referendum
    "Q1656682",  # event
    "Q273120",  # protest
    "Q645883",  # military operation
    "Q13427116",  # international agreement
    "Q766875",  # international treaty
    "Q11425",  # agreement / accord
}

COUNTRY_PLACE_P31: set[str] = {
    "Q6256",  # country
    "Q3624078",  # sovereign state
    "Q3024240",  # historical country
    "Q7275",  # state
}

REGION_PLACE_P31: set[str] = {
    "Q82794",  # geographic region
    "Q35657",  # U.S. state
    "Q10864048",  # first-level administrative division
    "Q150093",  # voivodeship of Poland
    "Q1221156",  # federated state of Germany
    "Q36784",  # region of France
    "Q16110",  # region of Italy
    "Q11828004",  # province
    "Q5107",  # continent
}

CITY_PLACE_P31: set[str] = {
    "Q515",  # city
    "Q5119",  # capital city
    "Q1549591",  # big city
    "Q3957",  # town
    "Q532",  # village
    "Q486972",  # human settlement
    "Q1637706",  # city with millions of inhabitants
    "Q200250",  # metropolis
    "Q2989454",  # federal city / autonomous city
    "Q15284",  # municipality
}

VENUE_PLACE_P31: set[str] = {
    "Q41176",  # building / venue
    "Q16560",  # palace
    "Q57660343",  # resort / retreat
}

PLACE_P31: set[str] = (
    COUNTRY_PLACE_P31
    | REGION_PLACE_P31
    | CITY_PLACE_P31
    | VENUE_PLACE_P31
    | {
        "Q2221906",  # geographic location
        "Q23442",  # island
    }
)

ORGANIZATION_P31: set[str] = {
    "Q43229",  # organization
    "Q7278",  # political party
    "Q484652",  # international organization
    "Q245065",  # intergovernmental organization
    "Q7210356",  # political organization
    "Q327333",  # government agency
    "Q163740",  # nonprofit organization
    "Q4830453",  # business
    "Q11204",  # legislature
    "Q7188",  # government
    "Q178706",  # institution
    "Q1127126",  # military alliance
    "Q4120211",  # regional organization
    "Q176799",  # military unit
    "Q31855",  # research institute
    "Q375011",  # supranational union
    "Q3623811",  # trade bloc / union
}

# Wikidata properties expressing relationships matching Caatch's ConnectionLabel
RELATION_MAPPINGS: tuple[tuple[str, str, str, str], ...] = (
    ("P710", "ATTENDED", "reverse", "Participant"),
    ("P1891", "ATTENDED", "reverse", "Signatory"),
    ("P1344", "ATTENDED", "forward", "Participant in"),
    ("P463", "MEMBER_OF", "forward", "Member of"),
    ("P102", "MEMBER_OF", "forward", "Member of political party"),
    ("P108", "MEMBER_OF", "forward", "Affiliated institution"),
    ("P276", "LOCATED_IN", "forward", "Location"),
    ("P159", "LOCATED_IN", "forward", "Headquarters location"),
    ("P17", "LOCATED_IN", "forward", "Country"),
    ("P131", "LOCATED_IN", "forward", "Located in administrative area"),
    ("P27", "LOCATED_IN", "forward", "Country of citizenship"),
    ("P551", "LOCATED_IN", "forward", "Residence"),
    ("P19", "LOCATED_IN", "forward", "Place of birth"),
)

# Wikidata time properties used to populate `occurred_at` and `ended_at` per entity type
OCCURRED_AT_PROPS: dict[str, tuple[str, ...]] = {
    "event": ("P580", "P585", "P571"),
    "person": ("P569",),
    "organization": ("P571",),
    "place": ("P571",),
}

ENDED_AT_PROPS: dict[str, tuple[str, ...]] = {
    "event": ("P582", "P576"),
    "person": ("P570",),
    "organization": ("P576",),
    "place": ("P576",),
}

_WD_TIME_RE = re.compile(r"^([+-])(\d{4,})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})")


@dataclass
class TransformedDataset:
    """Normalized Polars tables ready to persist as partitioned Parquet files."""

    entities: pl.DataFrame
    connections: pl.DataFrame
    sources: pl.DataFrame
    catalog: pl.DataFrame

    def entity_counts(self) -> dict[str, int]:
        counts = {et: 0 for et in ENTITY_TYPES}
        if self.entities.height > 0:
            for row in (
                self.entities.group_by("entity_type").len().iter_rows(named=True)
            ):
                counts[str(row["entity_type"])] = int(row["len"])
        return counts

    def entities_of_type(self, entity_type: str) -> pl.DataFrame:
        if self.entities.height == 0:
            return empty_frame(ENTITY_SCHEMA)
        return self.entities.filter(pl.col("entity_type") == entity_type)


def parse_wikidata_time(raw_time: str | None) -> datetime | None:
    """Parse a Wikidata time string (e.g. '+1945-02-04T00:00:00Z') into naive datetime."""
    if not raw_time:
        return None
    match = _WD_TIME_RE.match(raw_time.strip())
    if not match:
        return None
    sign, year_s, month_s, day_s, hour_s, minute_s, second_s = match.groups()
    if sign == "-":
        return None
    year = int(year_s)
    if year < 1 or year > 9999:
        return None
    month = max(1, min(12, int(month_s)))
    day = max(1, min(28, int(day_s))) if int(day_s) > 28 else max(1, int(day_s))
    try:
        exact_day = max(1, int(day_s))
        return datetime(
            year,
            month,
            exact_day,
            min(23, int(hour_s)),
            min(59, int(minute_s)),
            min(59, int(second_s)),
        )
    except ValueError:
        return datetime(year, month, day)


def _extract_entity_time(
    entity: dict[str, Any],
    entity_type: str,
    props_by_type: dict[str, tuple[str, ...]] = OCCURRED_AT_PROPS,
) -> datetime | None:
    claims_map = entity.get("claims", {})
    for prop_id in props_by_type.get(entity_type, ()):
        for claim in claims_map.get(prop_id, []):
            if claim.get("rank") == "deprecated":
                continue
            mainsnak = claim.get("mainsnak", {})
            if mainsnak.get("snaktype") != "value":
                continue
            datavalue = mainsnak.get("datavalue", {})
            if datavalue.get("type") == "time":
                parsed = parse_wikidata_time(datavalue.get("value", {}).get("time"))
                if parsed is not None:
                    return parsed
    return None


def _extract_qualifier_time(claim: dict[str, Any], prop_id: str) -> datetime | None:
    qualifiers = claim.get("qualifiers", {}).get(prop_id, [])
    for qual in qualifiers:
        if qual.get("snaktype") != "value":
            continue
        datavalue = qual.get("datavalue", {})
        if datavalue.get("type") == "time":
            parsed = parse_wikidata_time(datavalue.get("value", {}).get("time"))
            if parsed is not None:
                return parsed
    return None


def _extract_claim_references(
    claim: dict[str, Any],
) -> list[tuple[str, str | None, datetime | None]]:
    """Extract (url, title, published_at) tuples from Wikidata statement references (P854 / P1476 / P577)."""
    refs: list[tuple[str, str | None, datetime | None]] = []
    seen_urls: set[str] = set()
    for ref in claim.get("references", []):
        snaks = ref.get("snaks", {})
        urls: list[str] = []
        for snak in snaks.get("P854", []):
            if snak.get("snaktype") == "value":
                val = snak.get("datavalue", {}).get("value")
                if isinstance(val, str) and val.startswith(("http://", "https://")):
                    urls.append(val.strip())
        title: str | None = None
        for snak in snaks.get("P1476", []):
            if snak.get("snaktype") == "value":
                val = snak.get("datavalue", {}).get("value", {})
                if isinstance(val, dict) and isinstance(val.get("text"), str):
                    title = val["text"].strip() or None
                    break
        pub_dt: datetime | None = None
        for snak in snaks.get("P577", []):
            if snak.get("snaktype") == "value":
                val = snak.get("datavalue", {}).get("value", {})
                if isinstance(val, dict) and isinstance(val.get("time"), str):
                    pub_dt = parse_wikidata_time(val["time"])
                    if pub_dt is not None:
                        break
        for url in urls:
            if url not in seen_urls:
                seen_urls.add(url)
                refs.append((url, title, pub_dt))
    return refs


def _parse_iso_naive(raw: str | None) -> datetime | None:
    if not raw:
        return None
    try:
        dt = datetime.fromisoformat(raw.strip())
        if dt.tzinfo is not None:
            dt = dt.astimezone(UTC).replace(tzinfo=None)
        return dt
    except ValueError:
        return None


def classify_entity(
    qid: str,
    entity: dict[str, Any],
    *,
    seed_types: dict[str, str] | None = None,
    role_hints: dict[str, str] | None = None,
) -> str | None:
    """Classify a Wikidata entity into one of Caatch's 4 entity types."""
    if seed_types and qid in seed_types:
        return seed_types[qid]

    p31_qids = set(extract_claim_qids(entity, "P31"))

    if p31_qids & PERSON_P31:
        return "person"
    if p31_qids & EVENT_P31:
        return "event"
    if p31_qids & PLACE_P31:
        return "place"
    if p31_qids & ORGANIZATION_P31:
        return "organization"

    if entity.get("claims", {}).get("P569"):
        return "person"

    if role_hints and qid in role_hints:
        return role_hints[qid]

    return None


def _get_label(entity: dict[str, Any], lang: str) -> str | None:
    labels = entity.get("labels", {})
    if lang in labels:
        raw = labels[lang].get("value")
        if isinstance(raw, str):
            val = raw.strip()
            if val:
                return val
    for entry in labels.values():
        if isinstance(entry, dict):
            raw = entry.get("value")
            if isinstance(raw, str):
                val = raw.strip()
                if val:
                    return val
    return None


def _get_description(entity: dict[str, Any], lang: str) -> str | None:
    descriptions = entity.get("descriptions", {})
    if lang in descriptions:
        raw = descriptions[lang].get("value")
        if isinstance(raw, str):
            val = raw.strip()
            if val:
                return val
    return None


def _extract_coordinates(entity: dict[str, Any]) -> tuple[float | None, float | None]:
    """Extract (latitude, longitude) from Wikidata P625 globe-coordinate claims."""
    for claim in entity.get("claims", {}).get("P625", []):
        if claim.get("rank") == "deprecated":
            continue
        mainsnak = claim.get("mainsnak", {})
        if mainsnak.get("snaktype") != "value":
            continue
        datavalue = mainsnak.get("datavalue", {})
        if datavalue.get("type") != "globecoordinate":
            continue
        val = datavalue.get("value", {})
        lat = val.get("latitude")
        lon = val.get("longitude")
        if isinstance(lat, (int, float)) and isinstance(lon, (int, float)):
            return float(lat), float(lon)
    return None, None


def _classify_place_kind(qid: str, entity: dict[str, Any]) -> str | None:
    """Classify a Place entity as country, region, city, or venue."""
    if resolve_country(qid) is not None:
        return "country"
    p31_qids = set(extract_claim_qids(entity, "P31"))
    if p31_qids & COUNTRY_PLACE_P31:
        return "country"
    if p31_qids & CITY_PLACE_P31:
        return "city"
    if p31_qids & REGION_PLACE_P31:
        return "region"
    if p31_qids & VENUE_PLACE_P31:
        return "venue"
    return None


def _get_enwiki_title(entity: dict[str, Any], lang: str) -> str | None:
    site_key = f"{lang}wiki"
    sitelink = entity.get("sitelinks", {}).get(site_key, {})
    title = sitelink.get("title")
    return title.strip() if isinstance(title, str) and title.strip() else None


def transform_wikidata_snapshot(
    raw_entities: dict[str, dict[str, Any]],
    *,
    wikipedia_summaries: dict[str, WikipediaSummary] | None = None,
    seed_types: dict[str, str] | None = None,
    role_hints: dict[str, str] | None = None,
    known_entities: dict[str, tuple[str, str]] | None = None,
    language: str = "en",
    fetched_at: datetime | None = None,
) -> TransformedDataset:
    """Transform raw Wikidata entities + Wikipedia summaries using Polars LazyFrames."""
    now = fetched_at or datetime.now(UTC)
    now_naive = now.replace(tzinfo=None)
    ingest_date = now.date()
    wiki_map = wikipedia_summaries or {}

    entity_rows: list[dict[str, Any]] = []
    source_rows: list[dict[str, Any]] = []
    catalog_rows: list[dict[str, Any]] = []

    qid_index: dict[str, tuple[str, str, str, str | None]] = {}

    for requested_qid, entity in raw_entities.items():
        if "missing" in entity:
            catalog_rows.append(
                {
                    "source_name": "wikidata",
                    "external_id": requested_qid,
                    "entity_id": entity_uuid("wikidata", requested_qid),
                    "entity_type": (seed_types or {}).get(requested_qid, "unknown"),
                    "revision_id": None,
                    "upstream_modified": None,
                    "content_hash": "",
                    "last_fetched_at": now,
                    "status": "missing",
                }
            )
            continue

        canonical_qid = str(entity.get("id") or requested_qid)
        entity_type = classify_entity(
            canonical_qid,
            entity,
            seed_types=seed_types,
            role_hints=role_hints,
        )
        if entity_type is None:
            continue

        name = _get_label(entity, language)
        if not name:
            continue

        wiki_title = _get_enwiki_title(entity, language)
        wiki_summary = wiki_map.get(wiki_title) if wiki_title else None

        wd_description = _get_description(entity, language)
        description = (
            wiki_summary.extract
            if wiki_summary and wiki_summary.extract
            else wd_description
        )
        occurred_at = _extract_entity_time(entity, entity_type, OCCURRED_AT_PROPS)
        ended_at = _extract_entity_time(entity, entity_type, ENDED_AT_PROPS)

        eid = entity_uuid("wikidata", canonical_qid)
        rev_raw = entity.get("lastrevid")
        rev_id = str(rev_raw) if rev_raw is not None else None
        modified = entity.get("modified")
        modified_str = str(modified) if modified is not None else None
        modified_dt = _parse_iso_naive(modified_str)

        lat, lon = _extract_coordinates(entity)
        place_kind = (
            _classify_place_kind(canonical_qid, entity)
            if entity_type == "place"
            else None
        )
        country_code: str | None = None
        country_name: str | None = None
        region: str | None = None
        city: str | None = None

        direct_country = resolve_country(canonical_qid)
        if direct_country is not None:
            country_code = direct_country.iso2
            country_name = direct_country.name
        else:
            country_props = ("P17", "P27") if entity_type == "person" else ("P17",)
            for prop in country_props:
                for target_qid in extract_claim_qids(entity, prop):
                    c_info = resolve_country(target_qid)
                    if c_info is not None:
                        country_code = c_info.iso2
                        country_name = c_info.name
                        break
                if country_code is not None:
                    break

        if entity_type == "place":
            if place_kind == "city":
                city = name
            elif place_kind == "region":
                region = name

        row = {
            "id": eid,
            "entity_type": entity_type,
            "external_id": canonical_qid,
            "name": name,
            "description": description,
            "url": None,
            "publisher": None,
            "country_code": country_code,
            "country_name": country_name,
            "region": region,
            "city": city,
            "latitude": lat,
            "longitude": lon,
            "place_kind": place_kind,
            "occurred_at": occurred_at,
            "ended_at": ended_at,
            "published_at": None,
            "source_updated_at": modified_dt,
            "ingested_at": now_naive,
            "updated_at": now,
            "ingest_date": ingest_date,
        }
        entity_rows.append(row)
        qid_index[canonical_qid] = (eid, entity_type, name, rev_id)

        wd_url = f"https://www.wikidata.org/wiki/{canonical_qid}"
        source_rows.append(
            {
                "id": source_uuid(entity_type, eid, "wikidata", wd_url),
                "target_type": entity_type,
                "target_id": eid,
                "source_name": "wikidata",
                "external_id": canonical_qid,
                "url": wd_url,
                "title": f"Wikidata: {name} ({canonical_qid})",
                "revision_id": rev_id,
                "published_at": None,
                "source_updated_at": modified_dt,
                "fetched_at": now,
                "ingest_date": ingest_date,
            }
        )

        if wiki_title:
            if wiki_summary:
                wiki_url = wiki_summary.permalink_url or wiki_summary.url
                wiki_rev = wiki_summary.revision_id
                wiki_fetched = wiki_summary.fetched_at
            else:
                encoded = quote(wiki_title.replace(" ", "_"), safe="")
                wiki_url = f"https://{language}.wikipedia.org/wiki/{encoded}"
                wiki_rev = None
                wiki_fetched = now
            source_rows.append(
                {
                    "id": source_uuid(entity_type, eid, "wikipedia", wiki_url),
                    "target_type": entity_type,
                    "target_id": eid,
                    "source_name": "wikipedia",
                    "external_id": wiki_title,
                    "url": wiki_url,
                    "title": f"Wikipedia: {wiki_title}",
                    "revision_id": wiki_rev,
                    "published_at": None,
                    "source_updated_at": None,
                    "fetched_at": wiki_fetched,
                    "ingest_date": ingest_date,
                }
            )

        catalog_rows.append(
            {
                "source_name": "wikidata",
                "external_id": canonical_qid,
                "entity_id": eid,
                "entity_type": entity_type,
                "revision_id": rev_id,
                "upstream_modified": modified_str,
                "content_hash": content_hash(
                    {
                        "id": eid,
                        "entity_type": entity_type,
                        "name": name,
                        "description": description,
                        "country_code": country_code,
                        "city": city,
                        "occurred_at": occurred_at,
                        "ended_at": ended_at,
                    }
                ),
                "last_fetched_at": now,
                "status": "redirected" if canonical_qid != requested_qid else "active",
            }
        )

    # Propagate structured geo fields (country, region, city, coords) from referenced Places
    row_by_qid: dict[str, dict[str, Any]] = {
        str(r["external_id"]): r for r in entity_rows if r.get("external_id")
    }

    def _inherit_geo(target_row: dict[str, Any], place_row: dict[str, Any]) -> None:
        if not target_row["country_code"] and place_row.get("country_code"):
            target_row["country_code"] = place_row["country_code"]
            target_row["country_name"] = place_row["country_name"]
        if not target_row["region"] and place_row.get("region"):
            target_row["region"] = place_row["region"]
        if not target_row["city"] and place_row.get("city"):
            target_row["city"] = place_row["city"]
        if target_row["latitude"] is None and place_row.get("latitude") is not None:
            target_row["latitude"] = place_row["latitude"]
            target_row["longitude"] = place_row["longitude"]

    # Pass A: Place -> Place (venue -> city -> region -> country)
    for _ in range(2):
        for qid, row in row_by_qid.items():
            if row["entity_type"] != "place":
                continue
            raw_ent = raw_entities.get(qid)
            if not raw_ent:
                continue
            for prop in ("P131", "P17"):
                for ref_qid in extract_claim_qids(raw_ent, prop):
                    ref_row = row_by_qid.get(ref_qid)
                    if ref_row is not None:
                        _inherit_geo(row, ref_row)

    # Pass B: Place -> Event / Organization / Person
    geo_props_by_type: dict[str, tuple[str, ...]] = {
        "event": ("P276", "P131", "P17"),
        "organization": ("P159", "P131", "P17"),
        "person": ("P551", "P19", "P27"),
    }
    for qid, row in row_by_qid.items():
        props = geo_props_by_type.get(str(row["entity_type"]))
        if not props:
            continue
        raw_ent = raw_entities.get(qid)
        if not raw_ent:
            continue
        for prop in props:
            for ref_qid in extract_claim_qids(raw_ent, prop):
                ref_row = row_by_qid.get(ref_qid)
                if ref_row is not None:
                    _inherit_geo(row, ref_row)
                elif not row["country_code"]:
                    c_info = resolve_country(ref_qid)
                    if c_info is not None:
                        row["country_code"] = c_info.iso2
                        row["country_name"] = c_info.name

    lookup_index: dict[str, tuple[str, str]] = {
        **(known_entities or {}),
        **{qid: (eid, etype) for qid, (eid, etype, _, _) in qid_index.items()},
    }

    connection_rows: list[dict[str, Any]] = []
    for origin_qid, (
        origin_id,
        origin_type,
        origin_name,
        origin_rev,
    ) in qid_index.items():
        origin_entity = raw_entities.get(origin_qid)
        if not origin_entity:
            continue
        claims_map = origin_entity.get("claims", {})
        for prop_id, label, direction, rel_desc in RELATION_MAPPINGS:
            for claim in claims_map.get(prop_id, []):
                if claim.get("rank") == "deprecated":
                    continue
                mainsnak = claim.get("mainsnak", {})
                if mainsnak.get("snaktype") != "value":
                    continue
                datavalue = mainsnak.get("datavalue", {})
                if datavalue.get("type") != "wikibase-entityid":
                    continue
                target_qid = datavalue.get("value", {}).get("id")
                if not isinstance(target_qid, str) or target_qid not in lookup_index:
                    continue

                target_id, target_type = lookup_index[target_qid]
                if direction == "forward":
                    src_id, src_type = origin_id, origin_type
                    dst_id, dst_type = target_id, target_type
                else:
                    src_id, src_type = target_id, target_type
                    dst_id, dst_type = origin_id, origin_type

                if src_id == dst_id:
                    continue
                if not is_allowed_connection(src_type, label, dst_type):
                    continue

                start_time: datetime | None = None
                end_time: datetime | None = None
                if label in TEMPORAL_LABELS:
                    start_time = _extract_qualifier_time(claim, "P580")
                    end_time = _extract_qualifier_time(claim, "P582")

                cid = connection_uuid(src_id, dst_id, label, start_time, end_time)
                connection_rows.append(
                    {
                        "id": cid,
                        "source_id": src_id,
                        "target_id": dst_id,
                        "label": label,
                        "description": rel_desc,
                        "start_time": start_time,
                        "end_time": end_time,
                        "updated_at": now,
                        "ingest_date": ingest_date,
                    }
                )

                claim_url = f"https://www.wikidata.org/wiki/{origin_qid}#{prop_id}"
                source_rows.append(
                    {
                        "id": source_uuid("connection", cid, "wikidata", claim_url),
                        "target_type": "connection",
                        "target_id": cid,
                        "source_name": "wikidata",
                        "external_id": f"{origin_qid}#{prop_id}",
                        "url": claim_url,
                        "title": f"Wikidata {prop_id} ({rel_desc}) on {origin_name}",
                        "revision_id": origin_rev,
                        "published_at": None,
                        "source_updated_at": _parse_iso_naive(
                            str(origin_entity.get("modified"))
                            if origin_entity.get("modified") is not None
                            else None
                        ),
                        "fetched_at": now,
                        "ingest_date": ingest_date,
                    }
                )

                for ref_url, ref_title, ref_pub_dt in _extract_claim_references(claim):
                    source_rows.append(
                        {
                            "id": source_uuid(
                                "connection", cid, "wikidata_reference", ref_url
                            ),
                            "target_type": "connection",
                            "target_id": cid,
                            "source_name": "wikidata_reference",
                            "external_id": f"{origin_qid}#{prop_id}",
                            "url": ref_url,
                            "title": ref_title
                            or f"Reference for {origin_name} ({prop_id})",
                            "revision_id": origin_rev,
                            "published_at": ref_pub_dt,
                            "source_updated_at": None,
                            "fetched_at": now,
                            "ingest_date": ingest_date,
                        }
                    )

    # Deduplicate and validate referential integrity lazily with Polars
    entities_lf = (
        pl.DataFrame(entity_rows, schema=ENTITY_SCHEMA)
        .lazy()
        .sort("updated_at")
        .unique(subset=["id"], keep="last")
        .sort(["entity_type", "name"])
        if entity_rows
        else empty_frame(ENTITY_SCHEMA).lazy()
    )

    known_id_lf = (
        pl.DataFrame(
            {"id": [eid for eid, _ in (known_entities or {}).values()]},
            schema={"id": pl.Utf8()},
        ).lazy()
        if known_entities
        else empty_frame({"id": pl.Utf8()}).lazy()
    )
    all_entity_ids_lf = pl.concat([entities_lf.select("id"), known_id_lf]).unique()

    if connection_rows:
        connections_lf = (
            pl.DataFrame(connection_rows, schema=CONNECTION_SCHEMA)
            .lazy()
            .with_columns(
                pl.when(pl.col("label").cast(pl.Utf8()).is_in(list(TEMPORAL_LABELS)))
                .then(pl.col("start_time"))
                .otherwise(None)
                .alias("start_time"),
                pl.when(pl.col("label").cast(pl.Utf8()).is_in(list(TEMPORAL_LABELS)))
                .then(pl.col("end_time"))
                .otherwise(None)
                .alias("end_time"),
            )
            .sort("updated_at")
            .unique(subset=["id"], keep="last")
            .join(all_entity_ids_lf, left_on="source_id", right_on="id", how="semi")
            .join(all_entity_ids_lf, left_on="target_id", right_on="id", how="semi")
            .sort(["label", "source_id", "target_id"])
        )
    else:
        connections_lf = empty_frame(CONNECTION_SCHEMA).lazy()

    valid_targets_lf = pl.concat(
        [
            all_entity_ids_lf.rename({"id": "target_id"}),
            connections_lf.select(pl.col("id").alias("target_id")),
        ]
    ).unique()

    if source_rows:
        sources_lf = (
            pl.DataFrame(source_rows, schema=SOURCE_SCHEMA)
            .lazy()
            .sort("fetched_at")
            .unique(subset=["id"], keep="last")
            .join(valid_targets_lf, on="target_id", how="semi")
            .sort(["target_type", "target_id", "source_name", "url"])
        )
    else:
        sources_lf = empty_frame(SOURCE_SCHEMA).lazy()

    if catalog_rows:
        catalog_lf = (
            pl.DataFrame(catalog_rows, schema=CATALOG_SCHEMA)
            .lazy()
            .sort("last_fetched_at")
            .unique(subset=["source_name", "external_id"], keep="last")
            .sort(["source_name", "external_id"])
        )
    else:
        catalog_lf = empty_frame(CATALOG_SCHEMA).lazy()

    return TransformedDataset(
        entities=entities_lf.collect(),
        connections=connections_lf.collect(),
        sources=sources_lf.collect(),
        catalog=catalog_lf.collect(),
    )
