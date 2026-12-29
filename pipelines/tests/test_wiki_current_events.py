"""Unit tests for the Wikipedia Current Events Portal adapter & sampled GDELT windows."""

from datetime import UTC, date, datetime

import httpx
import pytest

from caatch_pipelines.config import FetchConfig
from caatch_pipelines.sources.gdelt import (
    generate_slice_timestamps_for_window,
    normalize_entity_name,
)
from caatch_pipelines.sources.wiki_current_events import (
    WikiCurrentEventsClient,
    parse_portal_day_wikitext,
    portal_title_for_date,
    transform_portal_events,
)


def test_parse_and_transform_wikipedia_current_events() -> None:
    sample_wikitext = """
{{Current events|year=2026|month=12|day=28|top=yes}}
'''Politics and elections'''
*[[Poland–European Union relations]]
**Prime Minister [[Donald Tusk]] meets [[Ursula von der Leyen]] in [[Warsaw]], [[Poland]], to announce a joint European defense initiative. [https://www.reuters.com/world/europe/poland-eu-defense (Reuters)]
'''Armed conflicts and attacks'''
*[[2026 Cuban crisis]]
**The [[United States]] announces new diplomatic measures involving [[Donald Trump]]. [https://www.bbc.com/news/world-us-123 (BBC)]
"""
    ev_date = date(2026, 12, 28)
    parsed = parse_portal_day_wikitext(sample_wikitext, ev_date)
    assert len(parsed) == 2
    assert parsed[0].category == "Politics and elections"
    assert parsed[0].topic == "Poland–European Union relations"
    assert "Donald Tusk" in parsed[0].wiki_titles
    assert (
        parsed[0].citations[0][0]
        == "https://www.reuters.com/world/europe/poland-eu-defense"
    )

    tusk_id = "11111111-1111-1111-1111-111111111111"
    warsaw_id = "22222222-2222-2222-2222-222222222222"
    ds = transform_portal_events(
        parsed,
        known_by_name={
            ("person", normalize_entity_name("Donald Tusk")): tusk_id,
            ("place", normalize_entity_name("Warsaw")): warsaw_id,
        },
        allowed_countries=frozenset({"PL", "US"}),
        fetched_at=datetime(2026, 12, 28, 20, 0, tzinfo=UTC),
    )

    events = ds.entities_of_type("event").to_dicts()
    pubs = ds.entities_of_type("publication").to_dicts()
    assert len(events) == 2
    assert len(pubs) == 2
    assert pubs[0]["published_at"] == datetime(2026, 12, 28, 0, 0)
    assert pubs[0]["occurred_at"] is None
    assert any(
        c["source_id"] == tusk_id and c["label"] == "ATTENDED"
        for c in ds.connections.to_dicts()
    )
    assert any(
        c["target_id"] == warsaw_id and c["label"] == "LOCATED_IN"
        for c in ds.connections.to_dicts()
    )


@pytest.mark.asyncio
async def test_wiki_current_events_client_batch_fetch_and_sampled_gdelt_window() -> (
    None
):
    d = date(2026, 12, 28)
    title = portal_title_for_date(d)
    assert title == "Portal:Current_events/2026_December_28"

    def _handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "query": {
                    "normalized": [{"from": title, "to": title.replace("_", " ")}],
                    "pages": [
                        {
                            "title": title.replace("_", " "),
                            "revisions": [
                                {
                                    "slots": {
                                        "main": {
                                            "content": "'''International relations'''\n**[[NATO]] and [[Poland]] sign a Baltic security agreement in [[Warsaw]]. [https://www.politico.eu/article/nato-baltic (Politico)]"
                                        }
                                    }
                                }
                            ],
                        }
                    ],
                }
            },
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(_handler)) as http:
        client = WikiCurrentEventsClient(FetchConfig(), http_client=http)
        res = await client.fetch_range(days=1, end_date=d)
    assert res.days_fetched == 1
    assert res.events_extracted == 1
    assert res.publications_extracted == 1

    # Verify daily sampled GDELT window generator
    daily = generate_slice_timestamps_for_window(
        "20261201180000", "20261205180000", max_slices=10, step_minutes=1440
    )
    assert daily == [
        "20261202180000",
        "20261203180000",
        "20261204180000",
        "20261205180000",
    ]
