"""Tests for exponential backoff retries, streaming sinks, and automatic backfill recovery."""

import json
import sqlite3
from datetime import UTC, datetime
from pathlib import Path

import httpx
import pytest

from caatch_pipelines.config import GdeltSourceConfig, SeedConfig
from caatch_pipelines.filters import IngestionFilterConfig
from caatch_pipelines.retry import RetryPolicy, retry_async
from caatch_pipelines.runner import run_backfill, run_stream_cycle
from caatch_pipelines.sinks import JsonlSink, WebhookSink, build_sink
from caatch_pipelines.sources.gdelt import generate_slice_timestamps_for_window
from caatch_pipelines.state import SyncStateStore
from caatch_pipelines.storage import ParquetStore
from caatch_pipelines.transform import TransformedDataset, transform_wikidata_snapshot
from tests.test_loader import _init_sqlite_schema
from tests.test_transform import _sample_raw_entities


@pytest.mark.asyncio
async def test_retry_async_exponential_backoff_recovers() -> None:
    attempts = 0

    async def _flaky() -> str:
        nonlocal attempts
        attempts += 1
        if attempts < 3:
            raise RuntimeError("transient network blip")
        return "ok"

    policy = RetryPolicy(
        max_attempts=4,
        base_delay_seconds=0.001,
        max_delay_seconds=0.01,
        jitter_ratio=0.0,
    )
    assert policy.delay_for_attempt(1) == pytest.approx(0.001)
    assert policy.delay_for_attempt(2) == pytest.approx(0.002)
    assert policy.delay_for_attempt(3) == pytest.approx(0.004)

    result = await retry_async(_flaky, policy=policy, retry_on=(RuntimeError,))
    assert result == "ok"
    assert attempts == 3


@pytest.mark.asyncio
async def test_streaming_sinks_parquet_jsonl_webhook_and_sqlite(tmp_path: Path) -> None:
    store = ParquetStore(tmp_path / "data")
    jsonl_path = tmp_path / "stream.jsonl"
    db_path = tmp_path / "stream.sqlite"
    _init_sqlite_schema(db_path)

    ds = transform_wikidata_snapshot(
        _sample_raw_entities(), fetched_at=datetime(2026, 6, 1, tzinfo=UTC)
    )

    # MultiSink: parquet + jsonl + sqlite database
    sink = build_sink(
        ["parquet", f"jsonl://{jsonl_path}", f"sqlite:///{db_path}"],
        store=store,
        retry_policy=RetryPolicy(max_attempts=2, base_delay_seconds=0.001),
    )
    try:
        metrics = await sink.emit(ds, batch_id="test_batch_1")
        assert metrics.entities_written == 5
        assert metrics.connections_written == 5
    finally:
        await sink.aclose()

    assert store.scan_entities().collect().height == 5
    lines = [
        json.loads(line) for line in jsonl_path.read_text(encoding="utf-8").splitlines()
    ]
    assert any(rec["record_type"] == "entity" for rec in lines)
    assert any(rec["record_type"] == "connection" for rec in lines)

    conn = sqlite3.connect(db_path)
    count = conn.execute("SELECT COUNT(*) FROM entity").fetchone()[0]
    conn.close()
    assert count == 5

    # WebhookSink with mock transport retrying a 503 before succeeding
    calls = 0

    def _handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls == 1:
            return httpx.Response(503, text="busy")
        payload = json.loads(request.content.decode("utf-8"))
        assert payload["batch_id"] == "wh_batch"
        assert len(payload["entities"]) == 5
        return httpx.Response(200, json={"ok": True})

    async with httpx.AsyncClient(transport=httpx.MockTransport(_handler)) as client:
        wh = WebhookSink(
            "https://sink.example.com/ingest",
            retry_policy=RetryPolicy(max_attempts=3, base_delay_seconds=0.001),
            http_client=client,
        )
        m = await wh.emit(ds, batch_id="wh_batch")
        assert m.entities_written == 5
        assert calls == 2

    # JsonlSink direct test
    j2 = JsonlSink(str(tmp_path / "single.jsonl"))
    await j2.emit(ds, batch_id="j2")
    assert (tmp_path / "single.jsonl").exists()


class _FakeGdeltClient:
    """Simulated GDELT client that fails on one slice once, then succeeds on backfill."""

    def __init__(self, dataset: TransformedDataset, fail_once_ts: str) -> None:
        self._dataset = dataset
        self._fail_once_ts = fail_once_ts
        self.failed_already = False
        self.requested: list[str] = []

    async def fetch_latest_timestamp(self) -> str:
        return "20261228183000"

    async def fetch_single_slice_dataset(
        self,
        slice_ts: str,
        gdelt_cfg: GdeltSourceConfig,
        resolved_filter: object,
        *,
        known_by_name: object = None,
        fetched_at: datetime | None = None,
    ) -> tuple[TransformedDataset, int]:
        self.requested.append(slice_ts)
        if slice_ts == self._fail_once_ts and not self.failed_already:
            self.failed_already = True
            raise RuntimeError("simulated GDELT 503 outage")
        return self._dataset, 1

    async def aclose(self) -> None:
        return None


@pytest.mark.asyncio
async def test_failed_slice_is_persisted_and_auto_backfilled(tmp_path: Path) -> None:
    store = ParquetStore(tmp_path / "data")
    cfg = SeedConfig(
        name="stream-test",
        filter=IngestionFilterConfig(scopes=["EU"]),
        gdelt=GdeltSourceConfig(enabled=True, lookback_hours=0.5, max_slices=2),
    )
    ds = transform_wikidata_snapshot(
        _sample_raw_entities(), fetched_at=datetime(2026, 12, 28, 18, 30, tzinfo=UTC)
    )
    fake_gd = _FakeGdeltClient(ds, fail_once_ts="20261228181500")
    fast_policy = RetryPolicy(max_attempts=1, base_delay_seconds=0.0)

    # Run 1: 20261228181500 fails and gets recorded in pending_backfills; 183000 succeeds
    res1 = await run_stream_cycle(
        cfg,
        store,
        sink_specs=["parquet"],
        retry_policy=fast_policy,
        gdelt_client=fake_gd,  # type: ignore[arg-type]
    )
    assert res1.slices_failed == 1
    assert res1.slices_processed == 1

    state = SyncStateStore(store.state_dir)
    pending = state.list_pending_backfills(source="gdelt")
    assert len(pending) == 1
    assert pending[0]["window_end"] == "20261228181500"

    # Run 2: backfill drains the failed window cleanly and clears pending_backfills
    bf_res = await run_backfill(
        cfg,
        store,
        sink_specs=["parquet"],
        retry_policy=fast_policy,
        gdelt_client=fake_gd,  # type: ignore[arg-type]
    )
    assert bf_res.slices_processed == 1
    assert bf_res.slices_failed == 0
    assert state.list_pending_backfills(source="gdelt") == []

    # Verify explicit window generator
    win = generate_slice_timestamps_for_window("20261228180000", "20261228184500")
    assert win == ["20261228181500", "20261228183000", "20261228184500"]
