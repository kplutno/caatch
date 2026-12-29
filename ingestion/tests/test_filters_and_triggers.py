"""High-signal tests for ingestion filter edge cases and post-ingest pipeline triggers."""

from typing import Self

import httpx
import pytest

from caatch_ingestion.filters import IngestionFilterConfig
from caatch_ingestion.retry import RetryPolicy
from caatch_ingestion.runner import (
    trigger_backend_pipeline,
    trigger_event_clustering,
    trigger_score_recompute,
)


def test_ingestion_filter_scopes_exclusions_regions_and_custom_scopes() -> None:
    flt = IngestionFilterConfig(
        scopes=["EU"],
        exclude_countries=["HU"],
        regions=["Masovia"],
        cities=["Warsaw"],
        start_year=2020,
        end_year=2026,
    )
    resolved = flt.resolve()
    assert "PL" in resolved.country_iso2
    assert "HU" not in resolved.country_iso2
    assert resolved.matches_country(iso2="PL")
    assert resolved.matches_country(iso3="POL")
    assert not resolved.matches_country(iso2="HU")
    assert resolved.matches_location(country_code="PL", region="Masovia", city="Warsaw")
    assert not resolved.matches_location(
        country_code="HU", region="Budapest", city="Budapest"
    )
    assert not resolved.matches_location(
        country_code="PL", region="Lesser Poland", city="Krakow"
    )
    assert resolved.fingerprint() == flt.resolve().fingerprint()
    summary = resolved.summary()
    assert "EU" in summary and "warsaw" in summary and "masovia" in summary

    custom = IngestionFilterConfig(
        scopes=["VISEGRAD"],
        custom_scopes={"VISEGRAD": ["PL", "CZ", "SK", "HU"]},
    ).resolve()
    assert custom.country_iso2 == {"PL", "CZ", "SK", "HU"}

    world_minus_us = IngestionFilterConfig(
        scopes=["WORLD"], exclude_countries=["US"]
    ).resolve()
    assert "US" not in world_minus_us.country_iso2
    assert "PL" in world_minus_us.country_iso2

    with pytest.raises(ValueError, match="Unknown scope"):
        IngestionFilterConfig(scopes=["NOT_A_REAL_SCOPE"]).resolve()


@pytest.mark.asyncio
async def test_post_ingest_triggers_retry_and_handle_transient_failures(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls = {"count": 0}

    class _FakeResponse:
        def __init__(self, status_code: int, payload: dict[str, object]) -> None:
            self.status_code = status_code
            self._payload = payload

        def raise_for_status(self) -> None:
            if self.status_code >= 400:
                req = httpx.Request(
                    "POST", "http://backend/api/system/jobs/cluster_events"
                )
                resp = httpx.Response(self.status_code, request=req)
                raise httpx.HTTPStatusError("err", request=req, response=resp)

        def json(self) -> dict[str, object]:
            return self._payload

    class _FlakyClient:
        def __init__(self, *args: object, **kwargs: object) -> None:
            pass

        async def __aenter__(self) -> Self:
            return self

        async def __aexit__(self, *args: object) -> None:
            return None

        async def post(
            self, url: str, params: dict[str, str] | None = None
        ) -> _FakeResponse:
            calls["count"] += 1
            if "always-fail" in url:
                return _FakeResponse(503, {"detail": "unavailable"})
            if calls["count"] == 1:
                return _FakeResponse(503, {"detail": "busy"})
            return _FakeResponse(200, {"status": "queued", "url": url})

    monkeypatch.setattr(httpx, "AsyncClient", _FlakyClient)
    policy = RetryPolicy(
        max_attempts=3, base_delay_seconds=0.001, max_delay_seconds=0.002
    )

    data = await trigger_backend_pipeline(
        "http://backend/api/system/jobs/cluster_events", retry_policy=policy
    )
    assert data["status"] == "queued"
    assert calls["count"] == 2

    assert (
        await trigger_event_clustering(
            "http://backend/always-fail", retry_policy=policy
        )
        is False
    )
    assert (
        await trigger_score_recompute("http://backend/always-fail", retry_policy=policy)
        is False
    )
