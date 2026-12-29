"""Wikipedia batched Action API summary client (20 titles/req) for extracts & permalinks."""

import asyncio
from collections.abc import Sequence
from datetime import UTC, datetime
from typing import Any, Self
from urllib.parse import quote

import httpx

from caatch_pipelines.config import FetchConfig
from caatch_pipelines.sources.base import WikipediaSummary

# MediaWiki `extracts` caps `exlimit` at 20 pages per request
WIKIPEDIA_BATCH_SIZE = 20


class WikipediaClient:
    """Async batched client for Wikipedia lead extracts and revision permalinks."""

    def __init__(
        self,
        fetch_config: FetchConfig,
        *,
        http_client: httpx.AsyncClient | None = None,
        concurrency: int = 4,
    ) -> None:
        self._cfg = fetch_config
        self._wiki_base = f"https://{fetch_config.language}.wikipedia.org"
        self._api_url = f"{self._wiki_base}/w/api.php"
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

    async def _fetch_batch(self, titles: list[str]) -> dict[str, WikipediaSummary]:
        params = {
            "action": "query",
            "format": "json",
            "formatversion": "2",
            "prop": "extracts|revisions|info",
            "exintro": "1",
            "explaintext": "1",
            "exsentences": "2",
            "exlimit": str(len(titles)),
            "rvprop": "ids",
            "inprop": "url",
            "redirects": "1",
            "titles": "|".join(titles),
        }
        headers = {"User-Agent": self._cfg.user_agent}
        async with self._semaphore:
            if self._cfg.request_delay_seconds > 0:
                await asyncio.sleep(self._cfg.request_delay_seconds)
            for attempt in range(4):
                try:
                    resp = await self._client.get(
                        self._api_url, params=params, headers=headers
                    )
                    if resp.status_code == 429 or resp.status_code >= 500:
                        if attempt < 3:
                            await asyncio.sleep(min(2.0**attempt, 10.0))
                            continue
                        return {}
                    resp.raise_for_status()
                    data: dict[str, Any] = resp.json()
                    return self._parse_batch_response(titles, data)
                except (httpx.TimeoutException, httpx.TransportError):
                    if attempt < 3:
                        await asyncio.sleep(min(2.0**attempt, 10.0))
                        continue
                    return {}
        return {}

    def _parse_batch_response(
        self, requested_titles: list[str], data: dict[str, Any]
    ) -> dict[str, WikipediaSummary]:
        query = data.get("query", {})
        now = datetime.now(UTC)

        # Resolve MediaWiki title normalization + redirects back to requested titles
        normalized = {
            item["from"]: item["to"]
            for item in query.get("normalized", [])
            if isinstance(item, dict) and "from" in item and "to" in item
        }
        redirects = {
            item["from"]: item["to"]
            for item in query.get("redirects", [])
            if isinstance(item, dict) and "from" in item and "to" in item
        }

        pages_by_title: dict[str, dict[str, Any]] = {}
        for page in query.get("pages", []):
            if not isinstance(page, dict) or page.get("missing"):
                continue
            title = page.get("title")
            if isinstance(title, str):
                pages_by_title[title] = page

        results: dict[str, WikipediaSummary] = {}
        for orig_title in requested_titles:
            resolved = normalized.get(orig_title, orig_title)
            resolved = redirects.get(resolved, resolved)
            page = pages_by_title.get(resolved)
            if not page:
                continue
            revs = page.get("revisions", [])
            rev_id: str | None = None
            if revs and isinstance(revs[0], dict) and revs[0].get("revid") is not None:
                rev_id = str(revs[0]["revid"])
            encoded = quote(resolved.replace(" ", "_"), safe="")
            page_url = page.get("fullurl") or f"{self._wiki_base}/wiki/{encoded}"
            permalink = (
                f"{self._wiki_base}/w/index.php?oldid={rev_id}" if rev_id else None
            )
            extract = page.get("extract")
            clean_extract = extract.strip() if isinstance(extract, str) else None
            results[orig_title] = WikipediaSummary(
                title=resolved,
                extract=clean_extract or None,
                url=page_url,
                permalink_url=permalink,
                revision_id=rev_id,
                fetched_at=now,
            )
        return results

    async def fetch_summaries(
        self, titles: Sequence[str]
    ) -> dict[str, WikipediaSummary]:
        """Fetch summaries in batches of 20 titles concurrently via MediaWiki Action API."""
        unique_titles = list(dict.fromkeys(t.strip() for t in titles if t.strip()))
        batches = [
            unique_titles[i : i + WIKIPEDIA_BATCH_SIZE]
            for i in range(0, len(unique_titles), WIKIPEDIA_BATCH_SIZE)
        ]
        if not batches:
            return {}
        parts = await asyncio.gather(*(self._fetch_batch(b) for b in batches))
        merged: dict[str, WikipediaSummary] = {}
        for part in parts:
            merged.update(part)
        return merged
