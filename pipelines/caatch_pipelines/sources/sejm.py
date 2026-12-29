"""Official Sejm RP Open Data API adapter (Polish Parliament: MPs, clubs, committees, sittings).

Source: https://api.sejm.gov.pl/sejm/term10 (public, structured JSON REST API).
Populates Poland's parliamentarians, parliamentary clubs/parties, committees,
constituency places, and recent legislative proceedings with full provenance links.
"""

import asyncio
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Self

import httpx
import polars as pl

from caatch_pipelines.config import FetchConfig, SejmSourceConfig
from caatch_pipelines.ids import connection_uuid, content_hash, entity_uuid, source_uuid
from caatch_pipelines.retry import RetryPolicy, retry_async
from caatch_pipelines.schemas import (
    CATALOG_SCHEMA,
    CONNECTION_SCHEMA,
    ENTITY_SCHEMA,
    SOURCE_SCHEMA,
    empty_frame,
)
from caatch_pipelines.sources.gdelt import normalize_entity_name
from caatch_pipelines.sources.wikipedia import WikipediaClient
from caatch_pipelines.transform import TransformedDataset

SEJM_API_BASE = "https://api.sejm.gov.pl/sejm"

_CLUB_FULL_NAMES: dict[str, str] = {
    "KO": "Civic Coalition (Koalicja Obywatelska)",
    "PO": "Civic Platform (Platforma Obywatelska)",
    "PO-KO": "Civic Platform – Civic Coalition (PO-KO)",
    "PiS": "Law and Justice (Prawo i Sprawiedliwość)",
    "Polska2050": "Poland 2050 (Polska 2050)",
    "Polska2050-TD": "Poland 2050 – Third Way",
    "PSL": "Polish People's Party (Polskie Stronnictwo Ludowe)",
    "PSL-TD": "Polish People's Party – Third Way (PSL-TD)",
    "PSL-KP": "Polish People's Party – Polish Coalition (PSL-KP)",
    "KP": "Polish Coalition (Koalicja Polska)",
    "KP-PSL": "Polish Coalition – PSL (KP-PSL)",
    "Lewica": "The Left (Lewica)",
    "SLD": "Democratic Left Alliance (Sojusz Lewicy Demokratycznej)",
    "LiD": "Left and Democrats (Lewica i Demokraci)",
    "Konfederacja": "Confederation (Konfederacja)",
    "Kukiz15": "Kukiz'15",
    "Kukiz'15": "Kukiz'15",
    "N": "Modern (.Nowoczesna)",
    ".Nowoczesna": "Modern (.Nowoczesna)",
    "RP": "Palikot's Movement (Ruch Palikota)",
    "TR": "Your Movement (Twój Ruch)",
    "SP": "United Poland (Solidarna Polska)",
    "PJN": "Poland Comes First (Polska Jest Najważniejsza)",
    "LPR": "League of Polish Families (Liga Polskich Rodzin)",
    "Samoobrona": "Self-Defence of the Republic of Poland (Samoobrona RP)",
    "Razem": "Left Together (Razem)",
    "Republikanie": "Free Republicans (Wolni Republikanie)",
    "niez.": "Independent MPs (Niezrzeszeni)",
}

SEJM_TERM_DATES: dict[int, tuple[datetime, datetime | None]] = {
    1: (datetime(1991, 11, 25), datetime(1993, 5, 31)),
    2: (datetime(1993, 10, 14), datetime(1997, 10, 19)),
    3: (datetime(1997, 10, 20), datetime(2001, 10, 18)),
    4: (datetime(2001, 10, 19), datetime(2005, 10, 18)),
    5: (datetime(2005, 10, 19), datetime(2007, 11, 4)),
    6: (datetime(2007, 11, 5), datetime(2011, 11, 7)),
    7: (datetime(2011, 11, 8), datetime(2015, 11, 11)),
    8: (datetime(2015, 11, 12), datetime(2019, 11, 11)),
    9: (datetime(2019, 11, 12), datetime(2023, 11, 12)),
    10: (datetime(2023, 11, 13), None),
}


@dataclass(frozen=True)
class SejmFetchResult:
    dataset: TransformedDataset
    mps_count: int
    clubs_count: int
    committees_count: int
    proceedings_count: int


def _parse_iso_date(raw: str | None) -> datetime | None:
    if not raw or not isinstance(raw, str):
        return None
    try:
        return datetime.strptime(raw.strip()[:10], "%Y-%m-%d")
    except ValueError:
        return None


class SejmClient:
    """Async client for the official Sejm RP Open Data JSON API."""

    def __init__(
        self,
        fetch_config: FetchConfig,
        *,
        http_client: httpx.AsyncClient | None = None,
        wikipedia_client: WikipediaClient | None = None,
        retry_policy: RetryPolicy | None = None,
        api_base: str = SEJM_API_BASE,
    ) -> None:
        self._cfg = fetch_config
        self._wiki_client = wikipedia_client
        self._api_base = api_base.rstrip("/")
        self._retry_policy = retry_policy or RetryPolicy(
            max_attempts=4, base_delay_seconds=1.0, max_delay_seconds=15.0
        )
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

    async def _get_json_list(self, url: str) -> list[dict[str, Any]]:
        async def _get() -> list[dict[str, Any]]:
            resp = await self._client.get(url)
            resp.raise_for_status()
            data = resp.json()
            return data if isinstance(data, list) else []

        try:
            return await retry_async(
                _get,
                policy=self._retry_policy,
                retry_on=(httpx.HTTPError, httpx.TimeoutException),
            )
        except (httpx.HTTPError, httpx.TimeoutException):
            return []

    async def fetch_dataset(
        self,
        sejm_cfg: SejmSourceConfig,
        *,
        known_by_name: dict[tuple[str, str], str] | None = None,
        fetched_at: datetime | None = None,
    ) -> SejmFetchResult:
        """Fetch MPs, parliamentary clubs, committees, and recent proceedings."""
        now = fetched_at or datetime.now(UTC)
        term_base = f"{self._api_base}/term{sejm_cfg.term}"

        mps, clubs, committees, proceedings = await asyncio.gather(
            self._get_json_list(f"{term_base}/MP"),
            self._get_json_list(f"{term_base}/clubs"),
            self._get_json_list(f"{term_base}/committees"),
            self._get_json_list(f"{term_base}/proceedings"),
        )

        # Optionally enrich active MPs with English Wikipedia summaries
        wiki_bios: dict[str, tuple[str, str, str | None]] = {}
        if self._cfg.enrich_wikipedia and mps:
            active_names = [
                str(m.get("firstLastName") or "").strip()
                for m in mps
                if m.get("active", True) and m.get("firstLastName")
            ]
            if active_names:
                if self._wiki_client is not None:
                    summaries = await self._wiki_client.fetch_summaries(active_names)
                else:
                    async with WikipediaClient(self._cfg) as wiki:
                        summaries = await wiki.fetch_summaries(active_names)
                for req_name, summary in summaries.items():
                    if (
                        summary.extract
                        and len(summary.extract) >= 25
                        and "may refer to:" not in summary.extract[:200].lower()
                    ):
                        wiki_bios[req_name] = (
                            summary.extract[:600],
                            summary.permalink_url or summary.url,
                            summary.revision_id,
                        )

        dataset = transform_sejm_data(
            mps=mps,
            clubs=clubs,
            committees=committees,
            proceedings=proceedings,
            term=sejm_cfg.term,
            max_proceedings=sejm_cfg.max_proceedings,
            known_by_name=known_by_name,
            wiki_bios=wiki_bios,
            fetched_at=now,
        )
        return SejmFetchResult(
            dataset=dataset,
            mps_count=len(mps),
            clubs_count=len(clubs),
            committees_count=len(committees),
            proceedings_count=min(len(proceedings), sejm_cfg.max_proceedings),
        )


def transform_sejm_data(
    *,
    mps: list[dict[str, Any]],
    clubs: list[dict[str, Any]],
    committees: list[dict[str, Any]],
    proceedings: list[dict[str, Any]],
    term: int = 10,
    max_proceedings: int = 12,
    known_by_name: dict[tuple[str, str], str] | None = None,
    wiki_bios: dict[str, tuple[str, str, str | None]] | None = None,
    fetched_at: datetime | None = None,
) -> TransformedDataset:
    """Transform Sejm RP JSON payloads into Caatch Parquet-ready entities, edges & sources."""
    now = fetched_at or datetime.now(UTC)
    now_naive = now.replace(tzinfo=None)
    ingest_date = now.date()
    name_index = dict(known_by_name or {})
    bio_map = wiki_bios or {}

    entity_records: list[dict[str, Any]] = []
    connection_records: list[dict[str, Any]] = []
    source_records: list[dict[str, Any]] = []
    catalog_records: list[dict[str, Any]] = []

    def _upsert_entity(
        *,
        entity_type: str,
        name: str,
        source_prefix: str,
        external_key: str,
        description: str | None = None,
        region: str | None = None,
        city: str | None = None,
        latitude: float | None = None,
        longitude: float | None = None,
        place_kind: str | None = None,
        occurred_at: datetime | None = None,
        ended_at: datetime | None = None,
    ) -> tuple[str, bool]:
        norm = normalize_entity_name(name)
        existing = name_index.get((entity_type, norm))
        if existing is not None:
            return existing, True
        eid = entity_uuid(source_prefix, external_key)
        name_index[(entity_type, norm)] = eid
        entity_records.append(
            {
                "id": eid,
                "entity_type": entity_type,
                "external_id": f"{source_prefix}:{external_key}",
                "name": name,
                "description": description,
                "url": None,
                "publisher": None,
                "country_code": "PL",
                "country_name": "Poland",
                "region": region,
                "city": city,
                "latitude": latitude,
                "longitude": longitude,
                "place_kind": place_kind,
                "occurred_at": occurred_at,
                "ended_at": ended_at,
                "published_at": None,
                "source_updated_at": None,
                "ingested_at": now_naive,
                "updated_at": now,
                "ingest_date": ingest_date,
            }
        )
        return eid, False

    def _add_conn(
        src_id: str,
        dst_id: str,
        label: str,
        description: str,
        *,
        start_time: datetime | None = None,
        end_time: datetime | None = None,
        source_url: str | None = None,
        source_title: str | None = None,
        published_at: datetime | None = None,
    ) -> None:
        if src_id == dst_id:
            return
        cid = connection_uuid(src_id, dst_id, label, start_time, end_time)
        connection_records.append(
            {
                "id": cid,
                "source_id": src_id,
                "target_id": dst_id,
                "label": label,
                "description": description,
                "start_time": start_time,
                "end_time": end_time,
                "updated_at": now,
                "ingest_date": ingest_date,
            }
        )
        if source_url:
            source_records.append(
                {
                    "id": source_uuid("connection", cid, "sejm_rp", source_url),
                    "target_type": "connection",
                    "target_id": cid,
                    "source_name": "sejm_rp",
                    "external_id": f"term{term}",
                    "url": source_url,
                    "title": source_title or f"Sejm RP (term {term})",
                    "revision_id": None,
                    "published_at": published_at,
                    "source_updated_at": None,
                    "fetched_at": now,
                    "ingest_date": ingest_date,
                }
            )

    # 1. Core Polish anchor Place (Warsaw) & Organization (Sejm of the Republic of Poland)
    warsaw_id, _ = _upsert_entity(
        entity_type="place",
        name="Warsaw",
        source_prefix="sejm_place",
        external_key="warsaw",
        description="Capital and largest city of Poland.",
        region="Mazowieckie",
        city="Warsaw",
        latitude=52.2297,
        longitude=21.0122,
        place_kind="city",
    )
    sejm_org_id, _ = _upsert_entity(
        entity_type="organization",
        name="Sejm of the Republic of Poland",
        source_prefix="sejm_org",
        external_key="sejm_rp",
        description="Lower house of the bicameral Parliament of Poland in Warsaw.",
        region="Mazowieckie",
        city="Warsaw",
        latitude=52.2253,
        longitude=21.0281,
    )
    _add_conn(sejm_org_id, warsaw_id, "LOCATED_IN", "Seat of parliament")

    # 2. Parliamentary clubs / parties
    club_id_by_code: dict[str, str] = {}
    club_join_by_mp: dict[tuple[int, str], tuple[datetime | None, str | None]] = {}
    for club in clubs:
        code = str(club.get("id") or "").strip()
        if not code:
            continue
        club_name = _CLUB_FULL_NAMES.get(code, f"Parliamentary Club {code} (Sejm RP)")
        club_url = f"https://www.sejm.gov.pl/Sejm{term}.nsf/kluby.xsp"
        cid, created_existing = _upsert_entity(
            entity_type="organization",
            name=club_name,
            source_prefix="sejm_club",
            external_key=f"term{term}:{code.lower()}",
            description=f"Parliamentary club in the {term}th term of the Sejm of the Republic of Poland.",
            region="Mazowieckie",
            city="Warsaw",
        )
        club_id_by_code[code] = cid
        _add_conn(cid, warsaw_id, "LOCATED_IN", "Parliamentary seat")
        if not created_existing:
            source_records.append(
                {
                    "id": source_uuid("organization", cid, "sejm_rp", club_url),
                    "target_type": "organization",
                    "target_id": cid,
                    "source_name": "sejm_rp",
                    "external_id": f"term{term}:club:{code}",
                    "url": club_url,
                    "title": f"Sejm RP: {club_name}",
                    "revision_id": None,
                    "published_at": None,
                    "source_updated_at": None,
                    "fetched_at": now,
                    "ingest_date": ingest_date,
                }
            )
        for member in club.get("members") or []:
            if isinstance(member, dict) and isinstance(member.get("id"), int):
                club_join_by_mp[(member["id"], code)] = (
                    _parse_iso_date(member.get("joinDate")),
                    str(member.get("function") or "").strip() or None,
                )

    # 3. Parliamentary committees
    committee_memberships: dict[int, list[tuple[str, datetime | None, str | None]]] = {}
    for comm in committees:
        code = str(comm.get("code") or "").strip()
        comm_name = str(comm.get("name") or "").strip()
        if not code or not comm_name:
            continue
        comm_url = f"https://www.sejm.gov.pl/Sejm{term}.nsf/agent.xsp?symbol=SKLADZESP&Zesp={code}"
        comm_id, existed = _upsert_entity(
            entity_type="organization",
            name=comm_name,
            source_prefix="sejm_committee",
            external_key=f"term{term}:{code.lower()}",
            description=f"Parliamentary committee of the {term}th term Sejm of the Republic of Poland.",
            region="Mazowieckie",
            city="Warsaw",
            occurred_at=_parse_iso_date(comm.get("appointmentDate")),
        )
        _add_conn(comm_id, warsaw_id, "LOCATED_IN", "Sejm RP committee")
        if not existed:
            source_records.append(
                {
                    "id": source_uuid("organization", comm_id, "sejm_rp", comm_url),
                    "target_type": "organization",
                    "target_id": comm_id,
                    "source_name": "sejm_rp",
                    "external_id": f"term{term}:committee:{code}",
                    "url": comm_url,
                    "title": f"Sejm RP: {comm_name}",
                    "revision_id": None,
                    "published_at": _parse_iso_date(comm.get("appointmentDate")),
                    "source_updated_at": None,
                    "fetched_at": now,
                    "ingest_date": ingest_date,
                }
            )
        for member in comm.get("members") or []:
            if isinstance(member, dict) and isinstance(member.get("id"), int):
                committee_memberships.setdefault(member["id"], []).append(
                    (
                        comm_id,
                        _parse_iso_date(member.get("joinDate")),
                        str(member.get("function") or "").strip() or None,
                    )
                )

    # 4. Recent completed/active Sejm legislative sittings (Proceedings -> Events!)
    today_naive = now_naive.replace(hour=23, minute=59, second=59)
    past_procs: list[tuple[datetime, datetime, int, str]] = []
    for proc in proceedings:
        num = proc.get("number")
        dates_raw = proc.get("dates") or []
        title = str(proc.get("title") or "").strip()
        if not isinstance(num, int) or num <= 0 or not dates_raw:
            continue
        parsed_dates = [
            dt for dt in (_parse_iso_date(str(d)) for d in dates_raw) if dt is not None
        ]
        if not parsed_dates:
            continue
        start_dt = min(parsed_dates)
        end_dt = max(parsed_dates)
        if start_dt > today_naive:
            continue
        past_procs.append(
            (
                start_dt,
                end_dt,
                num,
                title or f"Sejm RP Sitting #{num} (Term {term})",
            )
        )

    past_procs.sort(key=lambda x: x[0], reverse=True)
    recent_procs = past_procs[:max_proceedings]
    sitting_events: list[tuple[str, datetime, str]] = []
    for start_dt, end_dt, num, title in recent_procs:
        proc_url = f"https://www.sejm.gov.pl/Sejm{term}.nsf/terminarz.xsp"
        ev_name = f"Sejm RP Sitting #{num} (Term {term})"
        ev_id, _ = _upsert_entity(
            entity_type="event",
            name=ev_name,
            source_prefix="sejm_sitting",
            external_key=f"term{term}:sitting:{num}",
            description=title,
            region="Mazowieckie",
            city="Warsaw",
            latitude=52.2253,
            longitude=21.0281,
            occurred_at=start_dt,
            ended_at=end_dt if end_dt != start_dt else None,
        )
        _add_conn(ev_id, warsaw_id, "LOCATED_IN", "Sejm RP plenary hall, Warsaw")
        source_records.append(
            {
                "id": source_uuid("event", ev_id, "sejm_rp", f"{proc_url}#s{num}"),
                "target_type": "event",
                "target_id": ev_id,
                "source_name": "sejm_rp",
                "external_id": f"term{term}:sitting:{num}",
                "url": f"{proc_url}#s{num}",
                "title": f"Sejm RP: {ev_name}",
                "revision_id": None,
                "published_at": start_dt,
                "source_updated_at": None,
                "fetched_at": now,
                "ingest_date": ingest_date,
            }
        )
        sitting_events.append((ev_id, start_dt, f"{proc_url}#s{num}"))

    # 5. Polish Members of Parliament (Persons + Clubs + Committees + Constituencies + Sittings)
    term_start, term_end = SEJM_TERM_DATES.get(term, (None, None))
    for mp in mps:
        mp_num = mp.get("id")
        full_name = str(mp.get("firstLastName") or "").strip()
        if not isinstance(mp_num, int) or not full_name:
            continue

        is_active = bool(mp.get("active", True))
        club_code = str(mp.get("club") or "").strip()
        district = str(mp.get("districtName") or "").strip() or None
        voivodeship = str(mp.get("voivodeship") or "").strip() or None
        birth_dt = _parse_iso_date(mp.get("birthDate"))
        mp_url = f"https://www.sejm.gov.pl/Sejm{term}.nsf/posel.xsp?id={mp_num:03d}"

        wiki_entry = bio_map.get(full_name)
        if wiki_entry is not None:
            desc = wiki_entry[0]
        else:
            club_label = _CLUB_FULL_NAMES.get(club_code, club_code) if club_code else ""
            parts = [f"Member of the Sejm of the Republic of Poland ({term}th term)"]
            if club_label:
                parts.append(club_label)
            if district:
                parts.append(f"constituency: {district}")
            desc = " · ".join(parts) + "."

        person_id, existed = _upsert_entity(
            entity_type="person",
            name=full_name,
            source_prefix="sejm_mp",
            external_key=f"term{term}:mp:{mp_num}",
            description=desc,
            region=voivodeship.title() if voivodeship else None,
            city=district,
            occurred_at=birth_dt,
        )

        # Official Sejm RP provenance + Wikipedia link if resolved
        source_records.append(
            {
                "id": source_uuid("person", person_id, "sejm_rp", mp_url),
                "target_type": "person",
                "target_id": person_id,
                "source_name": "sejm_rp",
                "external_id": f"term{term}:mp:{mp_num}",
                "url": mp_url,
                "title": f"Sejm RP: {full_name}",
                "revision_id": None,
                "published_at": term_start,
                "source_updated_at": None,
                "fetched_at": now,
                "ingest_date": ingest_date,
            }
        )
        if wiki_entry is not None:
            source_records.append(
                {
                    "id": source_uuid("person", person_id, "wikipedia", wiki_entry[1]),
                    "target_type": "person",
                    "target_id": person_id,
                    "source_name": "wikipedia",
                    "external_id": full_name,
                    "url": wiki_entry[1],
                    "title": f"Wikipedia: {full_name}",
                    "revision_id": wiki_entry[2],
                    "published_at": None,
                    "source_updated_at": None,
                    "fetched_at": now,
                    "ingest_date": ingest_date,
                }
            )

        if not existed:
            catalog_records.append(
                {
                    "source_name": "sejm_rp",
                    "external_id": f"term{term}:mp:{mp_num}",
                    "entity_id": person_id,
                    "entity_type": "person",
                    "revision_id": None,
                    "upstream_modified": None,
                    "content_hash": content_hash(
                        {"id": person_id, "name": full_name, "club": club_code}
                    ),
                    "last_fetched_at": now,
                    "status": "active",
                }
            )

        # Member of Sejm RP (dated with exact term boundaries for multi-decade timelines)
        _add_conn(
            person_id,
            sejm_org_id,
            "MEMBER_OF",
            f"Deputy ({term}th term)",
            start_time=term_start,
            end_time=term_end,
            source_url=mp_url,
            source_title=f"Sejm RP: {full_name}",
        )

        # Member of Parliamentary Club / Party (synthesizes club org on historical terms where /clubs is empty)
        if club_code:
            if club_code not in club_id_by_code:
                club_name = _CLUB_FULL_NAMES.get(
                    club_code, f"Parliamentary Club {club_code} (Sejm RP)"
                )
                club_url = f"https://www.sejm.gov.pl/Sejm{term}.nsf/kluby.xsp"
                cid, _ = _upsert_entity(
                    entity_type="organization",
                    name=club_name,
                    source_prefix="sejm_club",
                    external_key=f"club:{club_code.lower()}",
                    description=f"Parliamentary club in the Sejm of the Republic of Poland ({club_code}).",
                    region="Mazowieckie",
                    city="Warsaw",
                )
                club_id_by_code[club_code] = cid
                _add_conn(cid, warsaw_id, "LOCATED_IN", "Parliamentary seat")
                source_records.append(
                    {
                        "id": source_uuid("organization", cid, "sejm_rp", club_url),
                        "target_type": "organization",
                        "target_id": cid,
                        "source_name": "sejm_rp",
                        "external_id": f"term{term}:club:{club_code}",
                        "url": club_url,
                        "title": f"Sejm RP: {club_name}",
                        "revision_id": None,
                        "published_at": term_start,
                        "source_updated_at": None,
                        "fetched_at": now,
                        "ingest_date": ingest_date,
                    }
                )
            join_dt, role = club_join_by_mp.get((mp_num, club_code), (term_start, None))
            _add_conn(
                person_id,
                club_id_by_code[club_code],
                "MEMBER_OF",
                role or f"Club member ({term}th term)",
                start_time=join_dt or term_start,
                end_time=term_end,
                source_url=mp_url,
                source_title=f"Sejm RP: {full_name}",
            )

        # Member of Parliamentary Committees
        for comm_id, c_join, c_role in committee_memberships.get(mp_num, []):
            _add_conn(
                person_id,
                comm_id,
                "MEMBER_OF",
                c_role or "Committee member",
                start_time=c_join or term_start,
                end_time=term_end,
                source_url=mp_url,
                source_title=f"Sejm RP: {full_name}",
            )

        # Constituency Place in Poland
        if district:
            place_id, _ = _upsert_entity(
                entity_type="place",
                name=district,
                source_prefix="sejm_place",
                external_key=normalize_entity_name(district),
                description=f"Polish electoral constituency in {voivodeship.title()} Voivodeship."
                if voivodeship
                else "Polish electoral constituency.",
                region=voivodeship.title() if voivodeship else None,
                city=district,
                place_kind="city",
            )
            _add_conn(person_id, place_id, "LOCATED_IN", "Electoral constituency")

        # Active MPs participate in the latest Sejm legislative sittings (top 3 most recent)
        if is_active:
            for ev_id, ev_dt, ev_url in sitting_events[:3]:
                _add_conn(
                    person_id,
                    ev_id,
                    "ATTENDED",
                    "Parliamentary sitting",
                    source_url=ev_url,
                    source_title=f"Sejm RP sitting ({ev_dt.strftime('%Y-%m-%d')})",
                    published_at=ev_dt,
                )

    entities_df = (
        pl.DataFrame(entity_records, schema=ENTITY_SCHEMA)
        .sort("updated_at")
        .unique(subset=["id"], keep="last")
        if entity_records
        else empty_frame(ENTITY_SCHEMA)
    )
    connections_df = (
        pl.DataFrame(connection_records, schema=CONNECTION_SCHEMA)
        .sort("updated_at")
        .unique(subset=["id"], keep="last")
        if connection_records
        else empty_frame(CONNECTION_SCHEMA)
    )
    sources_df = (
        pl.DataFrame(source_records, schema=SOURCE_SCHEMA)
        .sort("fetched_at")
        .unique(subset=["id"], keep="last")
        if source_records
        else empty_frame(SOURCE_SCHEMA)
    )
    catalog_df = (
        pl.DataFrame(catalog_records, schema=CATALOG_SCHEMA)
        .sort("last_fetched_at")
        .unique(subset=["source_name", "external_id"], keep="last")
        if catalog_records
        else empty_frame(CATALOG_SCHEMA)
    )

    return TransformedDataset(
        entities=entities_df,
        connections=connections_df,
        sources=sources_df,
        catalog=catalog_df,
    )
