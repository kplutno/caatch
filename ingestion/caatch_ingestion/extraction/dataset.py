"""Reproducible dataset generation & benchmark evaluation for article link extraction.

Provides deterministic, seeded synthetic+curated datasets (JSONL + SHA-256 manifest)
so any model or provider (`none`, `ollama`, `gemini`, `openai`, `anthropic`, or a
fine-tuned local extractor) can be trained and benchmarked reproducibly.
"""

import hashlib
import json
import random
from dataclasses import asdict, dataclass
from datetime import UTC, datetime
from pathlib import Path

from caatch_ingestion.extraction.extractor import (
    ArticleLinkExtractor,
    normalize_text_key,
)
from caatch_ingestion.extraction.models import ExtractedRelation
from caatch_ingestion.extraction.providers import SYSTEM_EXTRACTION_PROMPT

_SEED_SCENARIOS: tuple[dict[str, object], ...] = (
    {
        "person": "Donald Tusk",
        "role": "Polish Prime Minister",
        "org": "Civic Coalition",
        "event": "Warsaw Eastern Flank Defense Summit",
        "place": "Warsaw",
        "publisher_url": "https://notesfrompoland.com/2026/12/20/warsaw-defense-summit",
        "template": (
            "Polish Prime Minister {person} addressed European leaders at the {event} in {place} today. "
            "Speaking alongside allied defense ministers, {person} emphasized joint air-defense spending."
        ),
    },
    {
        "person": "Marco Rubio",
        "role": "U.S. Secretary of State",
        "org": "U.S. Department of State",
        "event": "Munich Transatlantic Security Conference",
        "place": "Munich",
        "publisher_url": "https://reuters.com/world/us/rubio-munich-security-2026",
        "template": (
            "U.S. Secretary of State {person} attended the {event} in {place} on Friday. "
            "Officials confirmed {person} met European foreign ministers to discuss NATO readiness."
        ),
    },
    {
        "person": "Mark Rutte",
        "role": "NATO Secretary General",
        "org": "NATO",
        "event": "Brussels Allied Defense Ministerial",
        "place": "Brussels",
        "publisher_url": "https://politico.eu/article/rutte-brussels-ministerial",
        "template": (
            "NATO Secretary General {person} hosted the {event} in {place}, calling on member states "
            "to accelerate joint munitions production across Europe."
        ),
    },
    {
        "person": "Ursula von der Leyen",
        "role": "European Commission President",
        "org": "European Commission",
        "event": "Strasbourg Industrial Competitiveness Forum",
        "place": "Strasbourg",
        "publisher_url": "https://euractiv.com/section/economy/vdl-strasbourg-forum",
        "template": (
            "European Commission President {person} addressed lawmakers at the {event} in {place}. "
            "The proposal outlines new funding for European grid infrastructure and defense."
        ),
    },
    {
        "person": "Roberta Metsola",
        "role": "European Parliament President",
        "org": "European Parliament",
        "event": "Luxembourg Rule of Law Symposium",
        "place": "Luxembourg",
        "publisher_url": "https://europarl.europa.eu/news/en/metsola-luxembourg",
        "template": (
            "European Parliament President {person} visited {place} and addressed delegates at the {event}. "
            "Lawmakers debated cross-border institutional coordination."
        ),
    },
)


@dataclass(frozen=True)
class LabeledArticleExample:
    """Single reproducible training/evaluation example with gold graph relations."""

    example_id: str
    url: str
    title: str
    body: str
    published_at: str
    gold_relations: tuple[ExtractedRelation, ...]


@dataclass(frozen=True)
class DatasetManifest:
    """Reproducibility manifest written alongside exported JSONL splits."""

    dataset_version: str
    seed: int
    train_count: int
    eval_count: int
    train_sha256: str
    eval_sha256: str
    generated_at: str


@dataclass(frozen=True)
class EvaluationReport:
    """Standardized extraction quality & efficiency benchmark report."""

    provider_name: str
    examples_evaluated: int
    true_positives: int
    false_positives: int
    false_negatives: int
    precision: float
    recall: float
    f1: float
    llm_calls: int
    total_tokens_est: int


def generate_extraction_dataset(
    *,
    seed: int = 42,
    num_examples: int = 20,
) -> tuple[list[LabeledArticleExample], list[LabeledArticleExample]]:
    """Deterministically generate seeded (train, eval) labeled extraction splits."""
    rng = random.Random(seed)
    examples: list[LabeledArticleExample] = []

    for idx in range(num_examples):
        scenario = _SEED_SCENARIOS[idx % len(_SEED_SCENARIOS)]
        person = str(scenario["person"])
        org = str(scenario["org"])
        event = str(scenario["event"])
        place = str(scenario["place"])
        role = str(scenario["role"])
        template = str(scenario["template"])
        base_url = str(scenario["publisher_url"])

        day = 1 + (idx % 28)
        month = 1 + ((idx // 28) % 12)
        pub_iso = f"2026-{month:02d}-{day:02d}T12:00:00"
        title = f"{person} at {event} in {place}"
        body = template.format(person=person, event=event, place=place)

        gold: list[ExtractedRelation] = [
            ExtractedRelation(
                source_name=person,
                source_type="person",
                label="ATTENDED",
                target_name=event,
                target_type="event",
                description="Attended event",
                evidence=title,
                confidence=1.0,
            ),
            ExtractedRelation(
                source_name=event,
                source_type="event",
                label="LOCATED_IN",
                target_name=place,
                target_type="place",
                description="Event location",
                evidence=title,
                confidence=1.0,
            ),
        ]
        if org in {
            "U.S. Department of State",
            "NATO",
            "European Commission",
            "European Parliament",
        }:
            gold.append(
                ExtractedRelation(
                    source_name=person,
                    source_type="person",
                    label="MEMBER_OF",
                    target_name=org,
                    target_type="organization",
                    description=role,
                    evidence=f"{role} {person}",
                    confidence=1.0,
                    ongoing=True,
                )
            )

        examples.append(
            LabeledArticleExample(
                example_id=f"ex-{seed}-{idx:04d}",
                url=f"{base_url}-{idx}",
                title=title,
                body=body,
                published_at=pub_iso,
                gold_relations=tuple(gold),
            )
        )

    rng.shuffle(examples)
    split_idx = max(1, int(len(examples) * 0.7))
    return examples[:split_idx], examples[split_idx:]


def _example_to_chat_record(ex: LabeledArticleExample) -> dict[str, object]:
    """Serialize one labeled example in standard chat fine-tuning JSONL format."""
    assistant_json = json.dumps(
        {
            "relations": [asdict(r) for r in ex.gold_relations],
        },
        ensure_ascii=False,
    )
    return {
        "id": ex.example_id,
        "url": ex.url,
        "published_at": ex.published_at,
        "messages": [
            {"role": "system", "content": SYSTEM_EXTRACTION_PROMPT},
            {
                "role": "user",
                "content": f"Headline: {ex.title}\nArticle lead:\n{ex.body}",
            },
            {"role": "assistant", "content": assistant_json},
        ],
        "gold_relations": [asdict(r) for r in ex.gold_relations],
    }


def _sha256_file(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def export_jsonl_dataset(
    output_dir: Path,
    *,
    seed: int = 42,
    num_examples: int = 20,
    dataset_version: str = "v1",
) -> DatasetManifest:
    """Write reproducible `train.jsonl`, `eval.jsonl`, and `manifest.json` with SHA-256 hashes."""
    output_dir.mkdir(parents=True, exist_ok=True)
    train_examples, eval_examples = generate_extraction_dataset(
        seed=seed, num_examples=num_examples
    )

    train_path = output_dir / "train.jsonl"
    eval_path = output_dir / "eval.jsonl"

    train_path.write_text(
        "\n".join(
            json.dumps(_example_to_chat_record(ex), ensure_ascii=False)
            for ex in train_examples
        )
        + "\n",
        encoding="utf-8",
    )
    eval_path.write_text(
        "\n".join(
            json.dumps(_example_to_chat_record(ex), ensure_ascii=False)
            for ex in eval_examples
        )
        + "\n",
        encoding="utf-8",
    )

    manifest = DatasetManifest(
        dataset_version=dataset_version,
        seed=seed,
        train_count=len(train_examples),
        eval_count=len(eval_examples),
        train_sha256=_sha256_file(train_path),
        eval_sha256=_sha256_file(eval_path),
        generated_at=datetime.now(UTC).isoformat(),
    )
    (output_dir / "manifest.json").write_text(
        json.dumps(asdict(manifest), indent=2) + "\n", encoding="utf-8"
    )
    return manifest


def _rel_key(rel: ExtractedRelation) -> tuple[str, str, str]:
    return (
        normalize_text_key(rel.source_name),
        rel.label,
        normalize_text_key(rel.target_name),
    )


async def evaluate_extractor(
    extractor: ArticleLinkExtractor,
    examples: list[LabeledArticleExample],
) -> EvaluationReport:
    """Benchmark any `ArticleLinkExtractor` (local or LLM) on labeled examples."""
    tp = fp = fn = llm_calls = total_tokens = 0
    for ex in examples:
        res = await extractor.extract_article(
            url=ex.url,
            raw_html_or_text=ex.body,
            title_hint=ex.title,
            force_llm=extractor.provider_name != "none",
        )
        if res.tier_used == "tier2_llm":
            llm_calls += 1
            total_tokens += res.raw_llm_tokens_est

        gold_keys = {_rel_key(r) for r in ex.gold_relations}
        pred_keys = {_rel_key(r) for r in res.relations}

        tp += len(gold_keys & pred_keys)
        fp += len(pred_keys - gold_keys)
        fn += len(gold_keys - pred_keys)

    precision = tp / (tp + fp) if (tp + fp) > 0 else 0.0
    recall = tp / (tp + fn) if (tp + fn) > 0 else 0.0
    f1 = (
        (2 * precision * recall / (precision + recall))
        if (precision + recall) > 0
        else 0.0
    )
    return EvaluationReport(
        provider_name=extractor.provider_name,
        examples_evaluated=len(examples),
        true_positives=tp,
        false_positives=fp,
        false_negatives=fn,
        precision=round(precision, 4),
        recall=round(recall, 4),
        f1=round(f1, 4),
        llm_calls=llm_calls,
        total_tokens_est=total_tokens,
    )
