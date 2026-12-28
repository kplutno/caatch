"""Wikidata SPARQL discovery and MediaWiki wbgetentities client."""

import asyncio
from collections.abc import Iterable, Sequence
from datetime import UTC, datetime
from typing import Any, Self

import httpx

from caatch_ingestion.config import FetchConfig, SparqlDiscoveryConfig
from caatch_ingestion.filters import ResolvedFilter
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
    "P1344",  # participant in (events!)
    "P463",  # member of
    "P102",  # member of political party
    "P108",  # employer / institution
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


def build_event_discovery_sparql(
    cfg: SparqlDiscoveryConfig,
    *,
    modified_since: datetime | None = None,
    event_class: str | None = None,
    limit: int | None = None,
    country_qids: Sequence[str] | None = None,
    organization_qids: Sequence[str] | None = None,
    start_year: int | None = None,
    end_year: int | None = None,
) -> str:
    """Build a bounded SPARQL query discovering historical or recent political events.

    Supports optional country (`P17`) and organization (`P710`/`P664`) filter pushdown,
    per-class scoping for fast Blazegraph execution, and `schema:dateModified` watermarks.
    """
    if event_class:
        cls_clause = f"  ?event wdt:P31 wd:{event_class} ."
    else:
        values = " ".join(f"wd:{qid}" for qid in cfg.event_classes)
        cls_clause = f"  VALUES ?cls {{ {values} }}\n  ?event wdt:P31 ?cls ."

    eff_start = start_year if start_year is not None else cfg.start_year
    eff_end = end_year if end_year is not None else cfg.end_year

    date_clause = ""
    if eff_start is not None or eff_end is not None:
        filters: list[str] = []
        if eff_start is not None:
            filters.append(f"YEAR(?date) >= {eff_start}")
        if eff_end is not None:
            filters.append(f"YEAR(?date) <= {eff_end}")
        date_clause = (
            f"\n  ?event wdt:P585|wdt:P580 ?date .\n  FILTER({' && '.join(filters)})"
        )

    geo_clause = ""
    if country_qids:
        c_values = " ".join(f"wd:{qid}" for qid in country_qids)
        geo_clause = (
            f"\n  VALUES ?country {{ {c_values} }}\n  ?event wdt:P17 ?country ."
        )

    org_clause = ""
    if organization_qids:
        o_values = " ".join(f"wd:{qid}" for qid in organization_qids)
        org_clause = (
            f"\n  VALUES ?org {{ {o_values} }}\n  ?event wdt:P710|wdt:P664 ?org ."
        )

    participant_clause = (
        "\n  ?event wdt:P710 ?participant ."
        if cfg.require_participants and not organization_qids
        else ""
    )

    modified_clause = ""
    if modified_since is not None:
        iso_ts = modified_since.astimezone(UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
        modified_clause = (
            "\n  ?event schema:dateModified ?modified ."
            f'\n  FILTER(?modified >= "{iso_ts}"^^xsd:dateTime)'
        )

    effective_limit = limit if limit is not None else cfg.limit
    return f"""
SELECT DISTINCT ?event WHERE {{
{cls_clause}{geo_clause}{org_clause}{date_clause}{participant_clause}{modified_clause}
}}
LIMIT {effective_limit}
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

    async def discover_events_sparql(
        self,
        cfg: SparqlDiscoveryConfig,
        *,
        modified_since: datetime | None = None,
        resolved_filter: ResolvedFilter | None = None,
    ) -> list[str]:
        """Run filter-aware per-class bounded SPARQL discovery queries."""
        if not cfg.enabled or not cfg.event_classes:
            return []

        country_qids: list[str] | None = None
        org_qids: list[str] | None = None
        start_year = cfg.start_year
        end_year = cfg.end_year

        if resolved_filter is not None:
            if not resolved_filter.is_worldwide and resolved_filter.country_qids:
                country_qids = sorted(resolved_filter.country_qids)
            if resolved_filter.organization_qids:
                org_qids = sorted(resolved_filter.organization_qids)
            if resolved_filter.start_year is not None:
                start_year = resolved_filter.start_year
            if resolved_filter.end_year is not None:
                end_year = resolved_filter.end_year

        per_class_limit = max(
            1, (cfg.limit + len(cfg.event_classes) - 1) // len(cfg.event_classes)
        )
        qids: list[str] = []
        seen: set[str] = set()

        async def _run_query(query: str) -> None:
            try:
                payload = await self._get_json(
                    self._sparql_url,
                    params={"query": query, "format": "json"},
                    extra_headers={"Accept": "application/sparql-results+json"},
                )
            except (httpx.HTTPError, httpx.TimeoutException):
                return
            bindings = payload.get("results", {}).get("bindings", [])
            for row in bindings:
                uri = row.get("event", {}).get("value", "")
                qid = uri.rsplit("/", 1)[-1]
                if qid.startswith("Q") and qid not in seen:
                    seen.add(qid)
                    qids.append(qid)
                    if len(qids) >= cfg.limit:
                        break

        # 1. Discover events matching scoped countries (or worldwide if unrestricted)
        for idx, event_cls in enumerate(cfg.event_classes):
            if len(qids) >= cfg.limit:
                break
            if idx > 0 and self._cfg.request_delay_seconds > 0:
                await asyncio.sleep(self._cfg.request_delay_seconds)
            remaining = cfg.limit - len(qids)
            query = build_event_discovery_sparql(
                cfg,
                modified_since=modified_since,
                event_class=event_cls,
                limit=min(per_class_limit, remaining),
                country_qids=country_qids,
                start_year=start_year,
                end_year=end_year,
            )
            await _run_query(query)

        # 2. Discover supranational/bloc events (e.g., EU, NATO, UN) where P17 may be omitted
        if org_qids and len(qids) < cfg.limit:
            org_limit = min(max(50, cfg.limit // 4), cfg.limit - len(qids))
            if self._cfg.request_delay_seconds > 0:
                await asyncio.sleep(self._cfg.request_delay_seconds)
            org_query = build_event_discovery_sparql(
                cfg,
                modified_since=modified_since,
                event_class=None,
                limit=org_limit,
                organization_qids=org_qids,
                start_year=start_year,
                end_year=end_year,
            )
            await _run_query(org_query)

        return qids

    async def discover_leaders_sparql(
        self,
        *,
        resolved_filter: ResolvedFilter | None = None,
        limit: int = 500,
    ) -> list[str]:
        """Discover current & recent heads of state/gov, MEPs, EU Commissioners, and national leaders."""
        country_qids = (
            sorted(resolved_filter.country_qids)
            if resolved_filter
            and not resolved_filter.is_worldwide
            and resolved_filter.country_qids
            else []
        )
        org_qids = set(resolved_filter.organization_qids) if resolved_filter else set()
        iso2_set = set(resolved_filter.country_iso2) if resolved_filter else set()
        include_eu = bool(
            (resolved_filter and resolved_filter.is_worldwide)
            or "Q458" in org_qids
            or "Q8889" in org_qids
            or "Q8880" in org_qids
            or bool(iso2_set & {"PL", "DE", "FR", "IT", "ES", "BE", "NL"})
        )
        include_pl = bool(
            (resolved_filter and resolved_filter.is_worldwide) or "PL" in iso2_set
        )

        queries: list[str] = []

        # 1. Current heads of state (P35) & heads of government (P6) of scoped countries
        if country_qids:
            c_vals = " ".join(f"wd:{q}" for q in country_qids)
            queries.append(
                f"""
SELECT DISTINCT ?person WHERE {{
  VALUES ?country {{ {c_vals} }}
  ?country wdt:P35|wdt:P6 ?person .
  ?person wdt:P31 wd:Q5 .
}}
LIMIT {min(limit, 200)}
""".strip()
            )

        # 2. Current European Union leaders: 10th-term MEPs, EU Commissioners, EU Council/Parliament leaders
        if include_eu:
            queries.append(
                f"""
SELECT DISTINCT ?person WHERE {{
  ?person wdt:P31 wd:Q5 .
  {{
    ?person p:P39 ?stmt .
    ?stmt ps:P39 wd:Q27169 .
    ?stmt pq:P2937 wd:Q126956761 .
  }} UNION {{
    ?person wdt:P39 wd:Q651203 .
    ?person p:P39 ?stmt2 .
    ?stmt2 ps:P39 wd:Q651203 .
    FILTER NOT EXISTS {{ ?stmt2 pq:P582 ?end . FILTER(YEAR(?end) < 2019) }}
  }} UNION {{
    VALUES ?euPos {{ wd:Q740126 wd:Q8882 wd:Q14212 wd:Q3409159 }}
    ?person p:P39 ?stmt3 .
    ?stmt3 ps:P39 ?euPos .
    FILTER NOT EXISTS {{ ?stmt3 pq:P582 ?end3 . FILTER(YEAR(?end3) < 2019) }}
  }}
}}
LIMIT {min(limit, 300)}
""".strip()
            )

        # 3. Polish cabinet ministers, Prime Ministers, Presidents & Marshals (2015+)
        if include_pl:
            queries.append(
                f"""
SELECT DISTINCT ?person WHERE {{
  ?person wdt:P31 wd:Q5 .
  ?person wdt:P27 wd:Q36 .
  ?person p:P39 ?stmt .
  ?stmt ps:P39 ?pos .
  VALUES ?pos {{
    wd:Q1054799 wd:Q213293 wd:Q18231344 wd:Q610212
    wd:Q1786371 wd:Q20105579 wd:Q20066847
  }}
  OPTIONAL {{ ?stmt pq:P582 ?end . }}
  FILTER(!BOUND(?end) || YEAR(?end) >= 2015)
}}
LIMIT {min(limit, 200)}
""".strip()
            )

        qids: list[str] = []
        seen: set[str] = set()
        for idx, query in enumerate(queries):
            if len(qids) >= limit:
                break
            if idx > 0 and self._cfg.request_delay_seconds > 0:
                await asyncio.sleep(self._cfg.request_delay_seconds)
            try:
                payload = await self._get_json(
                    self._sparql_url,
                    params={"query": query, "format": "json"},
                    extra_headers={"Accept": "application/sparql-results+json"},
                )
            except (httpx.HTTPError, httpx.TimeoutException):
                continue
            for row in payload.get("results", {}).get("bindings", []):
                uri = row.get("person", {}).get("value", "")
                qid = uri.rsplit("/", 1)[-1]
                if qid.startswith("Q") and qid not in seen:
                    seen.add(qid)
                    qids.append(qid)
                    if len(qids) >= limit:
                        break
        return qids

    async def fetch_entities(
        self,
        qids: Sequence[str],
        *,
        props: str = "info|labels|descriptions|claims|sitelinks",
    ) -> dict[str, dict[str, Any]]:
        """Concurrently batch-fetch full Wikidata entities via wbgetentities (up to 50/req)."""
        unique_qids = list(dict.fromkeys(q.strip() for q in qids if q.strip()))
        batches = list(_chunks(unique_qids, self._cfg.wikidata_batch_size))
        if not batches:
            return {}

        lang = self._cfg.language
        sitefilter = f"{lang}wiki"
        sem = asyncio.Semaphore(self._cfg.wikidata_concurrency)

        async def _fetch_batch(batch: list[str]) -> dict[str, dict[str, Any]]:
            async with sem:
                if self._cfg.request_delay_seconds > 0:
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
                out: dict[str, dict[str, Any]] = {}
                for qid, entity_data in payload.get("entities", {}).items():
                    if isinstance(entity_data, dict):
                        out[qid] = entity_data
                return out

        batch_results = await asyncio.gather(*(_fetch_batch(b) for b in batches))
        results: dict[str, dict[str, Any]] = {}
        for part in batch_results:
            results.update(part)
        return results

    async def fetch_revisions(self, qids: Sequence[str]) -> dict[str, RevisionInfo]:
        """Concurrently batch-check revisions via wbgetentities?props=info."""
        unique_qids = list(dict.fromkeys(q.strip() for q in qids if q.strip()))
        batches = list(_chunks(unique_qids, self._cfg.wikidata_batch_size))
        if not batches:
            return {}

        sem = asyncio.Semaphore(self._cfg.wikidata_concurrency)

        async def _fetch_rev_batch(batch: list[str]) -> dict[str, RevisionInfo]:
            async with sem:
                if self._cfg.request_delay_seconds > 0:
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
                out: dict[str, RevisionInfo] = {}
                for requested_qid, entity_data in payload.get("entities", {}).items():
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
                    out[requested_qid] = RevisionInfo(
                        external_id=requested_qid,
                        revision_id=str(lastrevid) if lastrevid is not None else None,
                        modified=entity_data.get("modified"),
                        missing=is_missing,
                        redirected_to=redirected_to,
                    )
                return out

        batch_results = await asyncio.gather(*(_fetch_rev_batch(b) for b in batches))
        revisions: dict[str, RevisionInfo] = {}
        for part in batch_results:
            revisions.update(part)
        return revisions
