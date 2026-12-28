"""Wikidata SPARQL discovery and MediaWiki wbgetentities client."""

import asyncio
from collections.abc import Iterable, Sequence
from typing import Any, Self

import httpx

from caatch_ingestion.config import FetchConfig, SparqlDiscoveryConfig
from caatch_ingestion.sources.base import RevisionInfo

WIKIDATA_API_URL = "https://www.wikidata.org/w/api.php"
WIKIDATA_SPARQL_URL = "https://query.wikidata.org/sparql"

# Wikidata property IDs used for neighbor hydration
EVENT_NEIGHBOR_PROPS: tuple[str, ...] = (
    "P710",  # participant
    "P1891",  # signatory
    "P664",  # organizer
    "P276",  # location
    "P17",  # country
    "P131",  # located in administrative territorial entity
)

PERSON_NEIGHBOR_PROPS: tuple[str, ...] = (
    "P463",  # member of
    "P102",  # member of political party
    "P27",  # country of citizenship
    "P19",  # place of birth
    "P551",  # residence
)

ORG_NEIGHBOR_PROPS: tuple[str, ...] = (
    "P159",  # headquarters location
    "P17",  # country
)

PLACE_NEIGHBOR_PROPS: tuple[str, ...] = (
    "P17",  # country
    "P131",  # located in administrative territorial entity
)


def extract_claim_qids(
    entity: dict[str, Any], prop_id: str, *, include_deprecated: bool = False
) -> list[str]:
    """Extract target QIDs from a Wikidata entity's claims for a property."""
    claims = entity.get("claims", {}).get(prop_id, [])
    qids: list[str] = []
    seen: set[str] = set()
    for claim in claims:
        if not include_deprecated and claim.get("rank") == "deprecated":
            continue
        mainsnak = claim.get("mainsnak", {})
        if mainsnak.get("snaktype") != "value":
            continue
        datavalue = mainsnak.get("datavalue", {})
        if datavalue.get("type") != "wikibase-entityid":
            continue
        value = datavalue.get("value", {})
        qid = value.get("id")
        if isinstance(qid, str) and qid.startswith("Q") and qid not in seen:
            seen.add(qid)
            qids.append(qid)
    return qids


def build_event_discovery_sparql(cfg: SparqlDiscoveryConfig) -> str:
    """Build a bounded SPARQL query discovering historical political events."""
    values = " ".join(f"wd:{qid}" for qid in cfg.event_classes)
    return f"""
SELECT DISTINCT ?event WHERE {{
  VALUES ?cls {{ {values} }}
  ?event wdt:P31 ?cls .
  ?event wdt:P585 ?date .
  FILTER(YEAR(?date) >= {cfg.start_year} && YEAR(?date) <= {cfg.end_year})
  ?event wdt:P710 ?participant .
}}
LIMIT {cfg.limit}
""".strip()


def _chunks(items: Sequence[str], size: int) -> Iterable[list[str]]:
    for idx in range(0, len(items), size):
        yield list(items[idx : idx + size])


class WikidataClient:
    """Async HTTP client for Wikidata SPARQL and MediaWiki Action API."""

    def __init__(
        self,
        fetch_config: FetchConfig,
        *,
        http_client: httpx.AsyncClient | None = None,
        api_url: str = WIKIDATA_API_URL,
        sparql_url: str = WIKIDATA_SPARQL_URL,
    ) -> None:
        self._cfg = fetch_config
        self._api_url = api_url
        self._sparql_url = sparql_url
        self._owns_client = http_client is None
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

    async def _get_json(
        self,
        url: str,
        params: dict[str, str],
        *,
        extra_headers: dict[str, str] | None = None,
        max_retries: int = 4,
    ) -> dict[str, Any]:
        headers = {"User-Agent": self._cfg.user_agent}
        if extra_headers:
            headers.update(extra_headers)

        last_exc: Exception | None = None
        for attempt in range(max_retries):
            try:
                response = await self._client.get(url, params=params, headers=headers)
                if response.status_code == 429 or response.status_code >= 500:
                    retry_after = response.headers.get("Retry-After")
                    delay = (
                        float(retry_after)
                        if retry_after and retry_after.replace(".", "", 1).isdigit()
                        else min(2.0**attempt, 16.0)
                    )
                    if attempt + 1 < max_retries:
                        await asyncio.sleep(delay)
                        continue
                response.raise_for_status()
                data: dict[str, Any] = response.json()
                return data
            except (httpx.TimeoutException, httpx.TransportError) as exc:
                last_exc = exc
                if attempt + 1 < max_retries:
                    await asyncio.sleep(min(2.0**attempt, 16.0))
                    continue
                raise
        if last_exc:
            raise last_exc
        raise RuntimeError(f"Failed to fetch JSON from {url}")

    async def discover_events_sparql(self, cfg: SparqlDiscoveryConfig) -> list[str]:
        """Run the bounded SPARQL discovery query and return event QIDs."""
        if not cfg.enabled or not cfg.event_classes:
            return []
        query = build_event_discovery_sparql(cfg)
        payload = await self._get_json(
            self._sparql_url,
            params={"query": query, "format": "json"},
            extra_headers={"Accept": "application/sparql-results+json"},
        )
        bindings = payload.get("results", {}).get("bindings", [])
        qids: list[str] = []
        seen: set[str] = set()
        for row in bindings:
            uri = row.get("event", {}).get("value", "")
            qid = uri.rsplit("/", 1)[-1]
            if qid.startswith("Q") and qid not in seen:
                seen.add(qid)
                qids.append(qid)
        return qids

    async def fetch_entities(
        self,
        qids: Sequence[str],
        *,
        props: str = "info|labels|descriptions|claims|sitelinks",
    ) -> dict[str, dict[str, Any]]:
        """Batch-fetch full Wikidata entities via wbgetentities (up to 50/req)."""
        unique_qids = list(dict.fromkeys(q.strip() for q in qids if q.strip()))
        results: dict[str, dict[str, Any]] = {}
        lang = self._cfg.language
        sitefilter = f"{lang}wiki"

        for idx, batch in enumerate(
            _chunks(unique_qids, self._cfg.wikidata_batch_size)
        ):
            if idx > 0 and self._cfg.request_delay_seconds > 0:
                await asyncio.sleep(self._cfg.request_delay_seconds)
            payload = await self._get_json(
                self._api_url,
                params={
                    "action": "wbgetentities",
                    "format": "json",
                    "ids": "|".join(batch),
                    "props": props,
                    "languages": lang,
                    "sitefilter": sitefilter,
                    "redirects": "yes",
                },
            )
            entities = payload.get("entities", {})
            for qid, entity_data in entities.items():
                if isinstance(entity_data, dict):
                    results[qid] = entity_data
        return results

    async def fetch_revisions(self, qids: Sequence[str]) -> dict[str, RevisionInfo]:
        """Lightweight batch revision check via wbgetentities?props=info."""
        unique_qids = list(dict.fromkeys(q.strip() for q in qids if q.strip()))
        revisions: dict[str, RevisionInfo] = {}

        for idx, batch in enumerate(
            _chunks(unique_qids, self._cfg.wikidata_batch_size)
        ):
            if idx > 0 and self._cfg.request_delay_seconds > 0:
                await asyncio.sleep(self._cfg.request_delay_seconds)
            payload = await self._get_json(
                self._api_url,
                params={
                    "action": "wbgetentities",
                    "format": "json",
                    "ids": "|".join(batch),
                    "props": "info",
                    "redirects": "yes",
                },
            )
            entities = payload.get("entities", {})
            for requested_qid, entity_data in entities.items():
                if not isinstance(entity_data, dict):
                    continue
                is_missing = "missing" in entity_data
                canonical_id = entity_data.get("id", requested_qid)
                redirected_to = (
                    canonical_id
                    if not is_missing and canonical_id != requested_qid
                    else None
                )
                lastrevid = entity_data.get("lastrevid")
                revisions[requested_qid] = RevisionInfo(
                    external_id=requested_qid,
                    revision_id=str(lastrevid) if lastrevid is not None else None,
                    modified=entity_data.get("modified"),
                    missing=is_missing,
                    redirected_to=redirected_to,
                )
        return revisions
