"""Polars Enum/temporal schemas and Caatch domain rules for partitioned Parquet."""

import polars as pl

ENTITY_TYPES: tuple[str, ...] = (
    "person",
    "event",
    "place",
    "organization",
    "publication",
)

ENTITY_TYPE_ENUM = pl.Enum(list(ENTITY_TYPES))
CONNECTION_LABEL_ENUM = pl.Enum(
    ["MEMBER_OF", "LOCATED_IN", "ATTENDED", "MENTIONS", "AUTHORED", "PART_OF"]
)
TARGET_TYPE_ENUM = pl.Enum(
    ["person", "event", "place", "organization", "publication", "connection"]
)
CATALOG_STATUS_ENUM = pl.Enum(["active", "missing", "redirected"])

# Mirrors backend/app/models/connection.py ALLOWED_CONNECTIONS
ALLOWED_CONNECTIONS: dict[str, dict[str, set[str]]] = {
    "person": {
        "LOCATED_IN": {"place"},
        "MEMBER_OF": {"organization"},
        "ATTENDED": {"event"},
        "AUTHORED": {"publication"},
    },
    "organization": {
        "LOCATED_IN": {"place"},
    },
    "event": {
        "LOCATED_IN": {"place"},
        "PART_OF": {"event"},
    },
    "place": {
        "LOCATED_IN": {"place"},
    },
    "publication": {
        "MENTIONS": {"event", "person", "organization", "place"},
        "LOCATED_IN": {"place"},
    },
}

# Mirrors backend/app/api/connection.py temporal_labels
TEMPORAL_LABELS: set[str] = {"MEMBER_OF"}

ENTITY_SCHEMA: dict[str, pl.DataType] = {
    "id": pl.Utf8(),
    "entity_type": ENTITY_TYPE_ENUM,
    "external_id": pl.Utf8(),
    "name": pl.Utf8(),
    "description": pl.Utf8(),
    "url": pl.Utf8(),
    "publisher": pl.Utf8(),
    "country_code": pl.Utf8(),
    "country_name": pl.Utf8(),
    "region": pl.Utf8(),
    "city": pl.Utf8(),
    "latitude": pl.Float64(),
    "longitude": pl.Float64(),
    "place_kind": pl.Utf8(),
    "occurred_at": pl.Datetime("us"),
    "ended_at": pl.Datetime("us"),
    "published_at": pl.Datetime("us"),
    "source_updated_at": pl.Datetime("us"),
    "ingested_at": pl.Datetime("us"),
    "is_journalist": pl.Boolean(),
    "updated_at": pl.Datetime("us", time_zone="UTC"),
    "ingest_date": pl.Date(),
}

CONNECTION_SCHEMA: dict[str, pl.DataType] = {
    "id": pl.Utf8(),
    "source_id": pl.Utf8(),
    "target_id": pl.Utf8(),
    "label": CONNECTION_LABEL_ENUM,
    "description": pl.Utf8(),
    "start_time": pl.Datetime("us"),
    "end_time": pl.Datetime("us"),
    "updated_at": pl.Datetime("us", time_zone="UTC"),
    "ingest_date": pl.Date(),
}

SOURCE_SCHEMA: dict[str, pl.DataType] = {
    "id": pl.Utf8(),
    "target_type": TARGET_TYPE_ENUM,
    "target_id": pl.Utf8(),
    "source_name": pl.Categorical(),
    "external_id": pl.Utf8(),
    "url": pl.Utf8(),
    "title": pl.Utf8(),
    "revision_id": pl.Utf8(),
    "published_at": pl.Datetime("us"),
    "source_updated_at": pl.Datetime("us"),
    "fetched_at": pl.Datetime("us", time_zone="UTC"),
    "ingest_date": pl.Date(),
}

CATALOG_SCHEMA: dict[str, pl.DataType] = {
    "source_name": pl.Categorical(),
    "external_id": pl.Utf8(),
    "entity_id": pl.Utf8(),
    "entity_type": pl.Utf8(),
    "revision_id": pl.Utf8(),
    "upstream_modified": pl.Utf8(),
    "content_hash": pl.Utf8(),
    "last_fetched_at": pl.Datetime("us", time_zone="UTC"),
    "status": CATALOG_STATUS_ENUM,
}


def empty_frame(schema: dict[str, pl.DataType]) -> pl.DataFrame:
    """Create an empty Polars DataFrame adhering strictly to the given schema."""
    return pl.DataFrame(schema=schema)


def is_allowed_connection(source_type: str, label: str, target_type: str) -> bool:
    """Return True if (source_type, label, target_type) is allowed by Caatch."""
    return target_type in ALLOWED_CONNECTIONS.get(source_type, {}).get(label, set())
