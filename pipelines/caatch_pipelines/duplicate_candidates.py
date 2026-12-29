"""Pretrained multilingual embedding duplicate-person discovery for human review.

Uses `sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2` (384-dim ONNX)
via Caatch's exchangeable `EmbeddingProvider` to embed people's biographies & names
into `entity_vector` (`vector_version = 'person_bio_minilm_v1'`), runs vectorized
cosine Top-K over people with descriptions + folded-name/surname blocking, applies
strict anti-false-positive vetoes, and upserts top pending review pairs into
`person_duplicate_candidate` for moderators/admins in `/admin`.
"""

from __future__ import annotations

import json
import math
import re
import time
import traceback
import unicodedata
import uuid
from collections import defaultdict
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from difflib import SequenceMatcher
from typing import Any

import asyncpg
import numpy as np

from caatch_pipelines.embeddings import EmbeddingProvider, get_default_embedder
from caatch_pipelines.precompute import finish_pipeline_run_sql, start_pipeline_run_sql

PERSON_BIO_VECTOR_VERSION = "person_bio_minilm_v1"

_LATIN_TRANSLIT = str.maketrans(
    {
        "ł": "l",
        "Ł": "L",
        "ß": "ss",
        "ø": "o",
        "Ø": "O",
        "æ": "ae",
        "Æ": "AE",
        "œ": "oe",
        "Œ": "OE",
        "đ": "d",
        "Đ": "D",
        "ð": "d",
        "Ð": "D",
        "þ": "th",
        "Þ": "TH",
    }
)
_NON_ALNUM_RE = re.compile(r"[^a-z0-9]+")
_PERSON_TITLES: frozenset[str] = frozenset(
    {
        "president",
        "prezydent",
        "prime",
        "premier",
        "minister",
        "marszalek",
        "posel",
        "senator",
        "rep",
        "representative",
        "governor",
        "gov",
        "chancellor",
        "king",
        "queen",
        "prince",
        "princess",
        "lord",
        "lady",
        "sir",
        "dr",
        "mr",
        "mrs",
        "ms",
        "prof",
        "gen",
        "general",
    }
)
_PLACEHOLDER_PREFIXES: tuple[str, ...] = (
    "public figure mentioned in ",
    "mentioned in news",
    "auto-extracted",
)


@dataclass(frozen=True)
class DuplicateDiscoveryStats:
    people_loaded: int = 0
    bios_embedded: int = 0
    cached_vectors_used: int = 0
    pairs_evaluated: int = 0
    candidates_upserted: int = 0
    duration_ms: float = 0.0


def _normalize_dsn(database_url: str) -> str:
    return (
        database_url.replace("cockroachdb+asyncpg://", "postgresql://")
        .replace("postgresql+asyncpg://", "postgresql://")
        .replace("cockroachdb://", "postgresql://")
    )


def _fold_person_name(name: str) -> str:
    trans = (name or "").translate(_LATIN_TRANSLIT)
    ascii_s = "".join(
        ch
        for ch in unicodedata.normalize("NFKD", trans)
        if not unicodedata.combining(ch)
    )
    cleaned = _NON_ALNUM_RE.sub(" ", ascii_s.lower()).strip()
    toks = [t for t in cleaned.split() if t]
    while len(toks) > 2 and toks[0] in _PERSON_TITLES:
        toks.pop(0)
    return " ".join(toks)


def _is_meaningful_bio(desc: str | None) -> bool:
    if not desc:
        return False
    s = desc.strip()
    if len(s) < 20:
        return False
    low = s.lower()
    return not any(low.startswith(p) for p in _PLACEHOLDER_PREFIXES)


def _is_wikidata_qid(ext_id: str | None) -> bool:
    return bool(
        ext_id and len(ext_id) >= 2 and ext_id[0] == "Q" and ext_id[1:].isdigit()
    )


def _trigram_cosine(a: str, b: str) -> float:
    if not a or not b:
        return 0.0
    pa, pb = f"  {a}  ", f"  {b}  "
    ta = {pa[i : i + 3] for i in range(len(pa) - 2)}
    tb = {pb[i : i + 3] for i in range(len(pb) - 2)}
    if not ta or not tb:
        return 0.0
    return len(ta & tb) / math.sqrt(len(ta) * len(tb))


def _person_name_similarity(norm_a: str, norm_b: str) -> float:
    if not norm_a or not norm_b:
        return 0.0
    if norm_a == norm_b:
        return 1.0
    base = 0.5 * SequenceMatcher(None, norm_a, norm_b).ratio() + 0.5 * _trigram_cosine(
        norm_a, norm_b
    )
    toks_a, toks_b = norm_a.split(), norm_b.split()
    if len(toks_a) >= 2 and len(toks_b) >= 2:
        if toks_a[0] == toks_b[0] and toks_a[-1] == toks_b[-1]:
            sa, sb = set(toks_a), set(toks_b)
            if sa <= sb or sb <= sa:
                base = max(base, 0.94)
        elif (
            SequenceMatcher(None, toks_a[0], toks_b[0]).ratio() >= 0.85
            and SequenceMatcher(None, toks_a[-1], toks_b[-1]).ratio() >= 0.88
        ):
            base = max(base, 0.90)
        elif (
            toks_a[0] == toks_b[0]
            and min(len(toks_a[-1]), len(toks_b[-1])) >= 4
            and (toks_a[-1].startswith(toks_b[-1]) or toks_b[-1].startswith(toks_a[-1]))
        ):
            base = max(base, 0.91)
    return min(1.0, base)


def _canonical_pair(id_a: uuid.UUID, id_b: uuid.UUID) -> tuple[uuid.UUID, uuid.UUID]:
    return (id_a, id_b) if str(id_a) < str(id_b) else (id_b, id_a)


def score_candidate_pair_dict(
    a: dict[str, Any],
    b: dict[str, Any],
    *,
    norm_a: str,
    norm_b: str,
    desc_sim: float,
    shared_neighbors: int,
) -> tuple[float, float, list[str]]:
    """Return `(combined_score, name_sim, reasons)` or `(0.0, ...)` if vetoed."""
    if not norm_a or not norm_b:
        return 0.0, 0.0, []

    occ_a, occ_b = a.get("occurred_at"), b.get("occurred_at")
    if occ_a is not None and occ_b is not None and abs(occ_a.year - occ_b.year) > 2:
        return 0.0, 0.0, []

    name_sim = _person_name_similarity(norm_a, norm_b)
    toks_a, toks_b = norm_a.split(), norm_b.split()
    shared_toks = set(toks_a) & set(toks_b)
    same_surname = bool(toks_a and toks_b and toks_a[-1] == toks_b[-1])
    same_first_init = bool(toks_a and toks_b and toks_a[0][:1] == toks_b[0][:1])

    has_bio_a = _is_meaningful_bio(a.get("description"))
    has_bio_b = _is_meaningful_bio(b.get("description"))
    min_bio_len = min(
        len((a.get("description") or "").strip()),
        len((b.get("description") or "").strip()),
    )

    cc_a = (a.get("country_code") or "").upper() or None
    cc_b = (b.get("country_code") or "").upper() or None
    same_cc = bool(cc_a and cc_b and cc_a == cc_b)
    diff_cc = bool(cc_a and cc_b and cc_a != cc_b)

    # Anti-false-positive guard for generic short bios ("Polish politician")
    if name_sim < 0.72:
        if not (has_bio_a and has_bio_b and desc_sim >= 0.78):
            return 0.0, name_sim, []
        if min_bio_len < 45 and not (same_surname and same_first_init):
            return 0.0, name_sim, []
        if not shared_toks and not same_first_init and desc_sim < 0.90:
            return 0.0, name_sim, []

    if diff_cc and name_sim < 0.90 and desc_sim < 0.88:
        return 0.0, name_sim, []

    ext_a, ext_b = a.get("external_id"), b.get("external_id")
    if (
        _is_wikidata_qid(ext_a)
        and _is_wikidata_qid(ext_b)
        and ext_a != ext_b
        and name_sim < 0.88
        and desc_sim < 0.90
    ):
        return 0.0, name_sim, []

    nb_bonus = min(0.14, 0.04 * math.log1p(shared_neighbors))
    cc_bonus = 0.05 if same_cc else 0.0
    if has_bio_a and has_bio_b and desc_sim > 0.0:
        combined = 0.50 * desc_sim + 0.40 * name_sim + nb_bonus + cc_bonus
    else:
        if name_sim < 0.84:
            return 0.0, name_sim, []
        combined = 0.82 * name_sim + nb_bonus + cc_bonus

    combined = round(min(0.99, max(0.0, combined)), 4)

    reasons: list[str] = []
    if has_bio_a and has_bio_b and desc_sim >= 0.60:
        reasons.append(f"Description embedding {round(desc_sim * 100)}%")
    if name_sim >= 0.72:
        reasons.append(f"Name similarity {round(name_sim * 100)}%")
    elif same_surname:
        reasons.append("Shared surname")
    if shared_neighbors > 0:
        reasons.append(f"{shared_neighbors} shared links")
    if same_cc and cc_a:
        reasons.append(f"Same country ({cc_a})")
    if occ_a is not None and occ_b is not None and occ_a.year == occ_b.year:
        reasons.append(f"Same birth year ({occ_a.year})")

    return combined, round(name_sim, 4), reasons


async def discover_duplicate_people_sql(
    database_url: str,
    *,
    max_people: int = 6000,
    min_score: float = 0.72,
    min_bio_cosine: float = 0.80,
    top_k_bio_neighbors: int = 8,
    max_candidates: int = 300,
    embedder: EmbeddingProvider | None = None,
    record_run: bool = True,
) -> DuplicateDiscoveryStats:
    """Embed people's descriptions with pretrained multilingual ONNX & upsert top duplicate pairs."""
    t0 = time.perf_counter()
    now = datetime.now(UTC).replace(tzinfo=None)
    enc = embedder or get_default_embedder()

    conn = await asyncpg.connect(_normalize_dsn(database_url))
    run_id = (
        await start_pipeline_run_sql(conn, "find_duplicate_people")
        if record_run
        else None
    )
    try:
        has_table = bool(
            await conn.fetchval(
                "SELECT COUNT(*) = 1 FROM information_schema.tables "
                "WHERE table_name = 'person_duplicate_candidate'"
            )
        )
        if not has_table:
            return DuplicateDiscoveryStats(
                duration_ms=round((time.perf_counter() - t0) * 1000.0, 2)
            )

        rows = await conn.fetch(
            """
            SELECT id, name, description, country_code, external_id, occurred_at,
                   connection_count, relevance_score
            FROM entity
            WHERE type = 'person' AND is_journalist = false
            ORDER BY connection_count DESC, relevance_score DESC, id ASC
            LIMIT $1
            """,
            max_people,
        )
        people = [dict(r) for r in rows]
        if len(people) < 2:
            return DuplicateDiscoveryStats(
                people_loaded=len(people),
                duration_ms=round((time.perf_counter() - t0) * 1000.0, 2),
            )

        by_id = {p["id"]: p for p in people}
        person_ids = list(by_id.keys())

        # 1. Load cached person_bio_minilm_v1 vectors
        cached_vecs: dict[uuid.UUID, np.ndarray] = {}
        for off in range(0, len(person_ids), 1000):
            vrows = await conn.fetch(
                """
                SELECT entity_id, vector_json
                FROM entity_vector
                WHERE entity_id = ANY($1::uuid[]) AND vector_version = $2
                """,
                person_ids[off : off + 1000],
                PERSON_BIO_VECTOR_VERSION,
            )
            for vr in vrows:
                try:
                    parsed = json.loads(vr["vector_json"])
                    if isinstance(parsed, list) and len(parsed) > 0:
                        arr = np.asarray(parsed, dtype=np.float32)
                        norm = float(np.linalg.norm(arr))
                        if norm > 0.0:
                            cached_vecs[vr["entity_id"]] = arr / norm
                except (TypeError, ValueError):
                    continue

        # 2. Embed people with meaningful biographies that are missing cached vectors
        bio_people = [p for p in people if _is_meaningful_bio(p.get("description"))]
        to_embed = [p for p in bio_people if p["id"] not in cached_vecs]
        if to_embed:
            texts = [
                f"{p['name']}. {(p.get('description') or '').strip()}" for p in to_embed
            ]
            raw_vecs = enc.embed_texts(texts)
            v_ids: list[uuid.UUID] = []
            v_dims: list[int] = []
            v_jsons: list[str] = []
            v_fcnts: list[int] = []
            for p, txt, vec in zip(to_embed, texts, raw_vecs, strict=True):
                arr = np.asarray(vec, dtype=np.float32)
                norm = float(np.linalg.norm(arr))
                if norm > 0.0:
                    arr = arr / norm
                cached_vecs[p["id"]] = arr
                v_ids.append(p["id"])
                v_dims.append(len(vec))
                v_jsons.append(json.dumps(vec))
                v_fcnts.append(max(1, len(txt.split())))

            for off in range(0, len(v_ids), 500):
                sl = slice(off, off + 500)
                await conn.execute(
                    """
                    INSERT INTO entity_vector
                        (entity_id, vector_dim, vector_json, norm, feature_count, vector_version, updated_at)
                    SELECT u.id, u.dim, u.vjson, 1.0, u.fcnt, $5::text, $6::timestamp
                    FROM unnest($1::uuid[], $2::int4[], $3::text[], $4::int4[]) AS u(id, dim, vjson, fcnt)
                    ON CONFLICT (entity_id) DO UPDATE SET
                        vector_dim = EXCLUDED.vector_dim,
                        vector_json = EXCLUDED.vector_json,
                        norm = 1.0,
                        feature_count = EXCLUDED.feature_count,
                        vector_version = EXCLUDED.vector_version,
                        updated_at = EXCLUDED.updated_at
                    """,
                    v_ids[sl],
                    v_dims[sl],
                    v_jsons[sl],
                    v_fcnts[sl],
                    PERSON_BIO_VECTOR_VERSION,
                    now,
                )

        # 3. Load 1-hop graph neighbors in two separate indexed queries (NO OR!)
        neighbors: dict[uuid.UUID, set[uuid.UUID]] = defaultdict(set)
        for off in range(0, len(person_ids), 500):
            chunk = person_ids[off : off + 500]
            for r in await conn.fetch(
                "SELECT source_id, target_id FROM connection WHERE source_id = ANY($1::uuid[])",
                chunk,
            ):
                neighbors[r["source_id"]].add(r["target_id"])
            for r in await conn.fetch(
                "SELECT source_id, target_id FROM connection WHERE target_id = ANY($1::uuid[])",
                chunk,
            ):
                neighbors[r["target_id"]].add(r["source_id"])

        # 4. Load already-resolved pairs so dismissed/merged decisions stay permanent
        resolved_pairs: set[tuple[uuid.UUID, uuid.UUID]] = set()
        for r in await conn.fetch(
            "SELECT person_a_id, person_b_id FROM person_duplicate_candidate WHERE status IN ('dismissed', 'merged')"
        ):
            resolved_pairs.add(_canonical_pair(r["person_a_id"], r["person_b_id"]))

        # 5. Candidate generation:
        #    Channel A: Vectorized cosine Top-K over embedded biographies (chunked 512 rows)
        candidate_pairs: dict[tuple[uuid.UUID, uuid.UUID], float] = {}
        embedded_bio_ids = [p["id"] for p in bio_people if p["id"] in cached_vecs]
        if len(embedded_bio_ids) >= 2:
            mat = np.vstack([cached_vecs[pid] for pid in embedded_bio_ids]).astype(
                np.float32
            )
            n_bio = mat.shape[0]
            for start in range(0, n_bio, 512):
                end = min(n_bio, start + 512)
                sims = mat[start:end] @ mat.T
                for local_i in range(end - start):
                    global_i = start + local_i
                    row_sims = sims[local_i]
                    row_sims[global_i] = -1.0
                    hits = np.flatnonzero(row_sims >= min_bio_cosine)
                    if hits.size == 0:
                        continue
                    if hits.size > top_k_bio_neighbors:
                        top_part = np.argpartition(
                            row_sims[hits], -top_k_bio_neighbors
                        )[-top_k_bio_neighbors:]
                        hits = hits[top_part]
                    pid_i = embedded_bio_ids[global_i]
                    for j_idx in hits.tolist():
                        pid_j = embedded_bio_ids[j_idx]
                        pair = _canonical_pair(pid_i, pid_j)
                        if pair in resolved_pairs:
                            continue
                        sim_val = float(row_sims[j_idx])
                        if sim_val > candidate_pairs.get(pair, 0.0):
                            candidate_pairs[pair] = sim_val

        #    Channel B: Folded name / surname / first-name blocking
        norm_map = {p["id"]: _fold_person_name(p["name"]) for p in people}
        blocks: dict[str, list[uuid.UUID]] = defaultdict(list)
        for p in people:
            folded_name = norm_map[p["id"]]
            if not folded_name:
                continue
            blocks[f"exact:{folded_name}"].append(p["id"])
            toks = folded_name.split()
            if len(toks) >= 2:
                blocks[f"last_fi:{toks[-1][:4]}:{toks[0][:2]}"].append(p["id"])
                blocks[f"last:{toks[-1][:6]}"].append(p["id"])

        for members in blocks.values():
            if len(members) < 2 or len(members) > 90:
                continue
            for i in range(len(members)):
                for j in range(i + 1, len(members)):
                    pair = _canonical_pair(members[i], members[j])
                    if pair in resolved_pairs or pair in candidate_pairs:
                        continue
                    va = cached_vecs.get(pair[0])
                    vb = cached_vecs.get(pair[1])
                    d_sim = (
                        float(np.clip(np.dot(va, vb), 0.0, 1.0))
                        if va is not None and vb is not None and va.shape == vb.shape
                        else 0.0
                    )
                    candidate_pairs[pair] = d_sim

        # 6. Score candidates & keep top `max_candidates`
        scored: list[
            tuple[float, float, float, int, list[str], uuid.UUID, uuid.UUID]
        ] = []
        for (pid_a, pid_b), desc_sim in candidate_pairs.items():
            shared_nb = len(neighbors.get(pid_a, set()) & neighbors.get(pid_b, set()))
            combined, name_sim, reasons = score_candidate_pair_dict(
                by_id[pid_a],
                by_id[pid_b],
                norm_a=norm_map[pid_a],
                norm_b=norm_map[pid_b],
                desc_sim=desc_sim,
                shared_neighbors=shared_nb,
            )
            if combined >= min_score:
                scored.append(
                    (
                        combined,
                        round(desc_sim, 4),
                        name_sim,
                        shared_nb,
                        reasons,
                        pid_a,
                        pid_b,
                    )
                )

        scored.sort(key=lambda x: (x[0], x[1], x[2]), reverse=True)
        top_items = scored[:max_candidates]

        if top_items:
            c_ids = [
                uuid.uuid5(uuid.NAMESPACE_URL, f"caatch:dup_person:{a}:{b}")
                for _, _, _, _, _, a, b in top_items
            ]
            a_ids = [a for _, _, _, _, _, a, _ in top_items]
            b_ids = [b for _, _, _, _, _, _, b in top_items]
            sims_arr = [s for s, _, _, _, _, _, _ in top_items]
            dsims_arr = [ds for _, ds, _, _, _, _, _ in top_items]
            nsims_arr = [ns for _, _, ns, _, _, _, _ in top_items]
            sh_arr = [sh for _, _, _, sh, _, _, _ in top_items]
            rsn_arr = [
                json.dumps(r, ensure_ascii=False) for _, _, _, _, r, _, _ in top_items
            ]

            await conn.execute(
                """
                INSERT INTO person_duplicate_candidate
                    (id, person_a_id, person_b_id, similarity_score, description_similarity,
                     name_similarity, shared_neighbors, match_reasons_json, status, created_at)
                SELECT u.id, u.pa, u.pb, u.sim, u.dsim, u.nsim, u.sh, u.rsn, 'pending', $9::timestamp
                FROM unnest(
                    $1::uuid[], $2::uuid[], $3::uuid[], $4::float8[], $5::float8[],
                    $6::float8[], $7::int4[], $8::text[]
                ) AS u(id, pa, pb, sim, dsim, nsim, sh, rsn)
                ON CONFLICT (person_a_id, person_b_id) DO UPDATE SET
                    similarity_score = EXCLUDED.similarity_score,
                    description_similarity = EXCLUDED.description_similarity,
                    name_similarity = EXCLUDED.name_similarity,
                    shared_neighbors = EXCLUDED.shared_neighbors,
                    match_reasons_json = EXCLUDED.match_reasons_json
                WHERE person_duplicate_candidate.status = 'pending'
                """,
                c_ids,
                a_ids,
                b_ids,
                sims_arr,
                dsims_arr,
                nsims_arr,
                sh_arr,
                rsn_arr,
                now,
            )

        duration_ms = round((time.perf_counter() - t0) * 1000.0, 2)
        stats = DuplicateDiscoveryStats(
            people_loaded=len(people),
            bios_embedded=len(to_embed),
            cached_vectors_used=len(cached_vecs) - len(to_embed),
            pairs_evaluated=len(candidate_pairs),
            candidates_upserted=len(top_items),
            duration_ms=duration_ms,
        )
        if record_run:
            await finish_pipeline_run_sql(
                conn,
                run_id,
                pipeline_name="find_duplicate_people",
                status="succeeded",
                duration_ms=duration_ms,
                summary=asdict(stats),
            )
        return stats
    except Exception as exc:
        duration_ms = round((time.perf_counter() - t0) * 1000.0, 2)
        if record_run:
            await finish_pipeline_run_sql(
                conn,
                run_id,
                pipeline_name="find_duplicate_people",
                status="failed",
                duration_ms=duration_ms,
                error_type=type(exc).__name__,
                error_message=f"{type(exc).__name__}: {exc}",
                error_traceback=traceback.format_exc(),
            )
        raise
    finally:
        await conn.close()
