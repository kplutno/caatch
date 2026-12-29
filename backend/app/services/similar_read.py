"""Thin async DB reader for precomputed Top-K similar people (`entity_similarity`).

All similarity vector computation runs strictly inside `caatch-pipelines`
(`graph-maintenance` CronJob). This module performs only a single indexed SQL join.
"""

import json
import uuid

from sqlmodel import col, select
from sqlmodel.ext.asyncio.session import AsyncSession

from app.models.entity import Entity
from app.models.similarity import EntitySimilarity, SimilarPersonRead


async def get_similar_people(
    session: AsyncSession,
    person_id: uuid.UUID,
    *,
    limit: int = 10,
) -> list[SimilarPersonRead]:
    """Return precomputed Top-K similar people for `person_id` ordered by score DESC."""
    stmt = (
        select(EntitySimilarity, Entity)
        .join(Entity, col(Entity.id) == col(EntitySimilarity.target_id))
        .where(col(EntitySimilarity.source_id) == person_id)
        .order_by(
            col(EntitySimilarity.score).desc(),
            col(Entity.relevance_score).desc(),
        )
        .limit(limit)
    )
    rows = (await session.exec(stmt)).all()
    items: list[SimilarPersonRead] = []
    for sim, target in rows:
        reasons: list[str] = []
        if sim.reasons_json:
            try:
                parsed = json.loads(sim.reasons_json)
                if isinstance(parsed, list):
                    reasons = [str(r) for r in parsed]
            except json.JSONDecodeError:
                reasons = []
        items.append(
            SimilarPersonRead(
                id=target.id,
                name=target.name,
                description=target.description,
                score=sim.score,
                graph_score=sim.graph_score,
                text_score=sim.text_score,
                geo_score=sim.geo_score,
                shared_events=sim.shared_events,
                shared_orgs=sim.shared_orgs,
                shared_places=sim.shared_places,
                reasons=reasons,
            )
        )
    return items
