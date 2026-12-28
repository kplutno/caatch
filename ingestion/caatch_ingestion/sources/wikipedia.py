"""Wikipedia REST API summary client for descriptions and permalink citations."""

import asyncio
from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Self
from urllib.parse import quote

import httpx

from caatch_ingestion.config import FetchConfig
from caatch_ingestion.sources.base import WikipediaSummary


class WikipediaClient:
    """Async client for fetching Wikipedia article summaries and revision permalinks."""

    def __init__(
        self,
        fetch_config: FetchConfig,
        *,
        http_client: httpx.AsyncClient | None = None,
        concurrency: int = 4,
    ) -> None:
        self._cfg = fetch_config
        self._base_url = f"https://{fetch_config.language}.wikipedia.org/api/rest_v1"
        self._wiki_base = f"https://{fetch_config.language}.wikipedia.org"
        self._owns_client = http_client is None
        self._semaphore = asyncio.Semaphore(max(1, concurrency))
        self._client = http_client or httpx.AsyncClient(
            timeout=fetch_config.timeout_seconds,
            headers={"User-Agent": fetch_config.user_agent},
            follow_redirects=True,
        )

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(self, *args: object) -> None:
        await self.aclose()

    async def aclose(self) -> None:
        if self._owns_client:
            await self._client.aclose()

    async def fetch_summary(self, title: str) -> WikipediaSummary | None:
        """Fetch summary and revision permalink for a single Wikipedia title."""
        encoded = quote(title.replace(" ", "_"), safe="")
        url = f"{self._base_url}/page/summary/{encoded}"
        headers = {
            "User-Agent": self._cfg.user_agent,
            "Accept": "application/json",
        }
        async with self._semaphore:
            if self._cfg.request_delay_seconds > 0:
                await asyncio.sleep(self._cfg.request_delay_seconds)
            for attempt in range(3):
                try:
                    resp = await self._client.get(url, headers=headers)
                    if resp.status_code == 404:
                        return None
                    if resp.status_code == 429 or resp.status_code >= 500:
                        if attempt < 2:
                            await asyncio.sleep(min(2.0**attempt, 8.0))
                            continue
                        return None
                    resp.raise_for_status()
                    data = resp.json()
                    page_url = (
                        data.get("content_urls", {}).get("desktop", {}).get("page")
                        or f"{self._wiki_base}/wiki/{encoded}"
                    )
                    revision = data.get("revision")
                    rev_str = str(revision) if revision is not None else None
                    permalink = (
                        f"{self._wiki_base}/w/index.php?oldid={rev_str}"
                        if rev_str
                        else None
                    )
                    extract = data.get("extract")
                    if isinstance(extract, str):
                        extract = extract.strip() or None
                    else:
                        extract = None
                    return WikipediaSummary(
                        title=data.get("title", title),
                        extract=extract,
                        url=page_url,
                        permalink_url=permalink,
                        revision_id=rev_str,
                        fetched_at=datetime.now(UTC),
                    )
                except (httpx.TimeoutException, httpx.TransportError):
                    if attempt < 2:
                        await asyncio.sleep(min(2.0**attempt, 8.0))
                        continue
                    return None
        return None

    async def fetch_summaries(
        self, titles: Sequence[str]
    ) -> dict[str, WikipediaSummary]:
        """Fetch summaries concurrently for a collection of unique Wikipedia titles."""
        unique_titles = list(dict.fromkeys(t.strip() for t in titles if t.strip()))
        tasks = [self.fetch_summary(title) for title in unique_titles]
        fetched = await asyncio.gather(*tasks)
        result: dict[str, WikipediaSummary] = {}
        for title, summary in zip(unique_titles, fetched, strict=True):
            if summary is not None:
                result[title] = summary
        return result
