"""Tests for deterministic UUIDv5 and content hash helpers."""

from datetime import datetime

from caatch_pipelines.ids import (
    connection_uuid,
    content_hash,
    entity_uuid,
    source_uuid,
)


def test_entity_uuid_is_deterministic_and_distinct() -> None:
    id1 = entity_uuid("wikidata", "Q131289")
    id2 = entity_uuid("wikidata", "Q131289")
    id3 = entity_uuid("wikidata", "Q8016")
    assert id1 == id2
    assert id1 != id3


def test_connection_uuid_includes_temporal_bounds() -> None:
    src = entity_uuid("wikidata", "Q8016")
    dst = entity_uuid("wikidata", "Q9626")
    c1 = connection_uuid(src, dst, "MEMBER_OF", datetime(1904, 1, 1), None)
    c2 = connection_uuid(src, dst, "MEMBER_OF", datetime(1924, 1, 1), None)
    c3 = connection_uuid(src, dst, "MEMBER_OF", datetime(1904, 1, 1), None)
    assert c1 == c3
    assert c1 != c2


def test_source_uuid_distinguishes_urls() -> None:
    eid = entity_uuid("wikidata", "Q131289")
    s1 = source_uuid("event", eid, "wikidata", "https://www.wikidata.org/wiki/Q131289")
    s2 = source_uuid(
        "event", eid, "wikipedia", "https://en.wikipedia.org/wiki/Yalta_Conference"
    )
    assert s1 != s2


def test_content_hash_is_order_independent() -> None:
    h1 = content_hash({"a": 1, "b": "x"})
    h2 = content_hash({"b": "x", "a": 1})
    assert h1 == h2
    assert len(h1) == 64
