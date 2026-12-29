"""Tests for the Publication Engine: URL canonicalization, outlet mapping, GDELT & RSS."""

from datetime import UTC, datetime

import httpx
import pytest

from caatch_ingestion.config import FetchConfig
from caatch_ingestion.publications import (
    PublicationEngine,
    canonicalize_url,
    fetch_rss_publications,
    parse_feed_xml,
    resolve_publisher,
)


def test_url_canonicalization_and_publisher_resolution() -> None:
    u1 = "https://www.reuters.com/world/europe/summit-2026/?utm_source=twitter&fbclid=abc#top"
    u2 = "https://reuters.com/world/europe/summit-2026"
    assert canonicalize_url(u1) == u2
    assert resolve_publisher(u1) == "Reuters"
    assert resolve_publisher("https://www.pap.pl/aktualnosci/news") == "PAP"
    assert (
        resolve_publisher("https://feeds.bbci.co.uk/news/world/europe/rss.xml") == "BBC"
    )


def test_publication_engine_deduplicates_urls_and_links_mentions() -> None:
    engine = PublicationEngine(fetched_at=datetime(2026, 12, 28, 19, 0, tzinfo=UTC))
    p1 = engine.register_publication(
        url="https://www.politico.eu/article/eu-summit/?utm_medium=social",
        title="EU leaders gather in Brussels",
        published_at=datetime(2026, 12, 28, 18, 0),
    )
    p2 = engine.register_publication(
        url="https://politico.eu/article/eu-summit",
        title="EU leaders gather in Brussels",
    )
    assert p1 is not None
    assert p1 == p2  # Same canonical URL -> single Publication UUID

    ev_id = "11111111-1111-1111-1111-111111111111"
    cid = engine.link_mention(
        publication_id=p1,
        target_id=ev_id,
        target_type="event",
        description="Reports on event",
        source_url="https://politico.eu/article/eu-summit",
    )
    assert cid is not None

    ds = engine.to_dataset()
    assert ds.entities.height == 1
    assert ds.entities["entity_type"][0] == "publication"
    assert ds.entities["publisher"][0] == "Politico Europe"
    assert ds.entities["url"][0] == "https://politico.eu/article/eu-summit"
    assert ds.connections.height == 1
    assert ds.connections["label"][0] == "MENTIONS"


@pytest.mark.asyncio
async def test_rss_feed_parsing_and_known_entity_mention_linking() -> None:
    rss_xml = """<?xml version="1.0" encoding="UTF-8"?>
    <rss version="2.0"><channel>
      <title>BBC Europe</title>
      <item>
        <title>Donald Tusk meets Ursula von der Leyen in Warsaw</title>
        <link>https://www.bbc.com/news/europe-12345?utm_source=rss</link>
        <description>European Union defense talks continue in Poland.</description>
        <pubDate>Mon, 28 Dec 2026 18:00:00 GMT</pubDate>
      </item>
    </channel></rss>"""

    items = parse_feed_xml(
        rss_xml, feed_url="https://feeds.bbci.co.uk/news/world/europe/rss.xml"
    )
    assert len(items) == 1
    assert items[0].publisher == "BBC"

    def _handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, text=rss_xml)

    tusk_id = "22222222-2222-2222-2222-222222222222"
    eu_id = "33333333-3333-3333-3333-333333333333"

    async with httpx.AsyncClient(transport=httpx.MockTransport(_handler)) as client:
        ds = await fetch_rss_publications(
            ["https://feeds.bbci.co.uk/news/world/europe/rss.xml"],
            fetch_config=FetchConfig(),
            known_by_name={
                ("person", "donald tusk"): tusk_id,
                ("organization", "european union"): eu_id,
            },
            http_client=client,
            fetched_at=datetime(2026, 12, 28, 19, 0, tzinfo=UTC),
        )

    assert ds.entities.height == 1
    assert ds.entities["publisher"][0] == "BBC"
    assert ds.entities["url"][0] == "https://bbc.com/news/europe-12345"
    target_ids = set(ds.connections["target_id"].to_list())
    assert {tusk_id, eu_id} <= target_ids


@pytest.mark.asyncio
async def test_rss_multilingual_surname_matching_and_event_promotion() -> None:
    pl_xml = """<?xml version="1.0" encoding="UTF-8"?>
    <rss version="2.0"><channel>
      <title>TVN24 Polska</title>
      <item>
        <title>Tusk i Sikorski rozmawiali z Zełenskim o bezpieczeństwie</title>
        <link>https://tvn24.pl/polska/tusk-sikorski-zelenski-st999</link>
        <description>Premier odniósł się także do stanowiska Kaczyńskiego.</description>
        <pubDate>Tue, 29 Dec 2026 09:00:00 GMT</pubDate>
      </item>
    </channel></rss>"""

    de_xml = """<?xml version="1.0" encoding="UTF-8"?>
    <rss version="2.0"><channel>
      <title>Tagesschau</title>
      <item>
        <title>Merz trifft Meloni und warnt mit Selenskyj vor Russland</title>
        <link>https://www.tagesschau.de/ausland/europa/merz-meloni-100.html</link>
        <description>Europäische Gipfelgespräche in Berlin.</description>
        <pubDate>Tue, 29 Dec 2026 09:30:00 GMT</pubDate>
      </item>
    </channel></rss>"""

    def _handler(request: httpx.Request) -> httpx.Response:
        if "tvn24.pl" in str(request.url):
            return httpx.Response(200, text=pl_xml)
        return httpx.Response(200, text=de_xml)

    tusk_id = "22222222-2222-2222-2222-222222222222"
    sikorski_id = "33333333-3333-3333-3333-333333333333"
    kaczynski_id = "44444444-4444-4444-4444-444444444444"
    zelensky_id = "55555555-5555-5555-5555-555555555555"
    merz_id = "66666666-6666-6666-6666-666666666666"
    meloni_id = "77777777-7777-7777-7777-777777777777"

    async with httpx.AsyncClient(transport=httpx.MockTransport(_handler)) as client:
        ds = await fetch_rss_publications(
            [
                "https://tvn24.pl/polska.xml",
                "https://www.tagesschau.de/infoservices/alle-meldungen-100~rss2.xml",
            ],
            fetch_config=FetchConfig(),
            known_by_name={
                ("person", "donald tusk"): tusk_id,
                ("person", "radosław sikorski"): sikorski_id,
                ("person", "jarosław kaczyński"): kaczynski_id,
                ("person", "volodymyr zelenskyy"): zelensky_id,
                ("person", "friedrich merz"): merz_id,
                ("person", "giorgia meloni"): meloni_id,
            },
            http_client=client,
            fetched_at=datetime(2026, 12, 29, 10, 0, tzinfo=UTC),
            create_events=True,
        )

    # 2 publications + 2 promoted events
    pubs = ds.entities.filter(ds.entities["entity_type"] == "publication")
    events = ds.entities.filter(ds.entities["entity_type"] == "event")
    assert pubs.height == 2
    assert events.height == 2
    assert set(events["country_code"].to_list()) == {"PL", "DE"}
    assert set(pubs["publisher"].to_list()) == {"TVN24", "Tagesschau"}

    # Every matched person has an ATTENDED edge to the promoted RSS event
    attended = ds.connections.filter(ds.connections["label"] == "ATTENDED")
    attended_people = set(attended["source_id"].to_list())
    assert attended_people == {
        tusk_id,
        sikorski_id,
        kaczynski_id,
        zelensky_id,
        merz_id,
        meloni_id,
    }

    # Each publication MENTIONS its promoted event
    mentions = ds.connections.filter(ds.connections["label"] == "MENTIONS")
    event_ids = set(events["id"].to_list())
    assert event_ids <= set(mentions["target_id"].to_list())
