"""Tests for journalist byline extraction and AUTHORED ingestion links."""

from datetime import UTC, datetime

import httpx
import pytest

from caatch_pipelines.config import FetchConfig
from caatch_pipelines.publications import (
    extract_journalist_names,
    fetch_rss_publications,
    parse_feed_xml,
)


def test_extract_journalist_names_cleans_bylines_and_rejects_agencies() -> None:
    assert extract_journalist_names("By Anne Applebaum") == ["Anne Applebaum"]
    assert extract_journalist_names(
        "Autor: Kamil Dziubka, Andrzej Stankiewicz (Onet)", publisher="Onet"
    ) == ["Kamil Dziubka", "Andrzej Stankiewicz"]
    assert extract_journalist_names("jan.kowalski@onet.pl (Jan Kowalski)") == [
        "Jan Kowalski"
    ]
    assert extract_journalist_names("Jan Kowalski i Anna Nowak") == [
        "Jan Kowalski",
        "Anna Nowak",
    ]
    # Agencies, desks, and publisher names are rejected
    assert extract_journalist_names("Redakcja Onet", publisher="Onet") == []
    assert extract_journalist_names("PAP / Reuters") == []
    assert extract_journalist_names("BBC News Staff", publisher="BBC") == []
    assert extract_journalist_names("admin") == []


def test_parse_feed_xml_extracts_rss_and_atom_authors() -> None:
    rss_xml = """<?xml version="1.0" encoding="UTF-8"?>
    <rss version="2.0" xmlns:dc="http://purl.org/dc/elements/1.1/">
      <channel>
        <title>Onet Wiadomości</title>
        <item>
          <title>Donald Tusk zapowiada nowy budżet</title>
          <link>https://onet.pl/wiadomosci/tusk-budzet</link>
          <description>Premier przedstawił założenia.</description>
          <dc:creator>Kamil Dziubka</dc:creator>
          <pubDate>Tue, 29 Dec 2026 09:00:00 +0000</pubDate>
        </item>
      </channel>
    </rss>"""
    items = parse_feed_xml(rss_xml, feed_url="https://onet.pl/rss")
    assert len(items) == 1
    assert items[0].authors == ("Kamil Dziubka",)

    atom_xml = """<?xml version="1.0" encoding="UTF-8"?>
    <feed xmlns="http://www.w3.org/2005/Atom">
      <title>Politico Europe</title>
      <entry>
        <title>EU defense summit opens in Brussels</title>
        <link href="https://politico.eu/article/eu-defense-summit" rel="alternate"/>
        <author><name>By Suzanne Lynch</name></author>
        <published>2026-12-29T08:00:00Z</published>
      </entry>
    </feed>"""
    atom_items = parse_feed_xml(atom_xml, feed_url="https://politico.eu/feed")
    assert len(atom_items) == 1
    assert atom_items[0].authors == ("Suzanne Lynch",)


@pytest.mark.asyncio
async def test_fetch_rss_publications_emits_journalists_and_authored_edges() -> None:
    rss_xml = """<?xml version="1.0" encoding="UTF-8"?>
    <rss version="2.0" xmlns:dc="http://purl.org/dc/elements/1.1/">
      <channel>
        <title>Onet</title>
        <item>
          <title>Donald Tusk spotkał się z liderami UE</title>
          <link>https://onet.pl/wiadomosci/tusk-liderzy-ue</link>
          <description>Rozmowy w Warszawie.</description>
          <dc:creator>Andrzej Stankiewicz</dc:creator>
          <pubDate>Tue, 29 Dec 2026 10:00:00 +0000</pubDate>
        </item>
      </channel>
    </rss>"""

    def _handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, text=rss_xml)

    async with httpx.AsyncClient(transport=httpx.MockTransport(_handler)) as client:
        ds = await fetch_rss_publications(
            ["https://onet.pl/rss"],
            fetch_config=FetchConfig(),
            known_by_name={
                ("person", "donald tusk"): "00000000-0000-0000-0000-000000000001"
            },
            http_client=client,
            fetched_at=datetime(2026, 12, 29, 11, 0, 0, tzinfo=UTC),
            create_events=True,
        )

    journalists = ds.entities.filter(
        (ds.entities["entity_type"] == "person")
        & (ds.entities["is_journalist"].fill_null(False))
    )
    assert journalists.height == 1
    j_row = journalists.row(0, named=True)
    assert j_row["name"] == "Andrzej Stankiewicz"
    assert j_row["is_journalist"] is True

    authored_edges = ds.connections.filter(ds.connections["label"] == "AUTHORED")
    assert authored_edges.height == 1
    assert authored_edges.row(0, named=True)["source_id"] == j_row["id"]
