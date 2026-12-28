import uuid
from typing import Annotated, Any

from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy import union
from sqlmodel import col, select
from sqlmodel.ext.asyncio.session import AsyncSession

from app.database import get_session
from app.models.connection import (
    Connection,
    get_entities_by_ids,
    get_entity_by_id,
)

router = APIRouter(prefix="/api")


@router.get("/entities/{entity_id}/network")
async def get_entity_network(
    entity_id: uuid.UUID,
    session: Annotated[AsyncSession, Depends(get_session)],
    depth: int = Query(default=2, ge=1, le=5),
    max_nodes: int = Query(default=200, ge=1, le=2000),
):
    # Verify anchor entity exists (single PK lookup)
    entity = await get_entity_by_id(session, entity_id)
    if not entity:
        raise HTTPException(status_code=404, detail="Entity not found")

    # Bounded, index-backed breadth-first traversal:
    # Each hop executes two native-UUID index lookups (outgoing via
    # ix_connection_source_target_label, incoming via ix_connection_target_source_label)
    # combined with UNION, enforcing `max_nodes` per hop to prevent supernode blowup.
    visited: list[uuid.UUID] = [entity_id]
    visited_set: set[uuid.UUID] = {entity_id}
    frontier: list[uuid.UUID] = [entity_id]

    for _ in range(depth):
        remaining = max_nodes - len(visited)
        if not frontier or remaining <= 0:
            break

        outgoing: Any = select(col(Connection.target_id).label("neighbor_id")).where(
            col(Connection.source_id).in_(frontier)
        )
        incoming: Any = select(col(Connection.source_id).label("neighbor_id")).where(
            col(Connection.target_id).in_(frontier)
        )
        neighbors_stmt = select(
            union(outgoing, incoming).subquery().c.neighbor_id
        ).limit(remaining + len(visited_set))
        res = await session.exec(neighbors_stmt)

        next_frontier: list[uuid.UUID] = []
        for raw_id in res.all():
            nid = uuid.UUID(raw_id) if isinstance(raw_id, str) else raw_id
            if nid not in visited_set:
                visited_set.add(nid)
                visited.append(nid)
                next_frontier.append(nid)
                if len(visited) >= max_nodes:
                    break
        frontier = next_frontier

    # Single-table IN query against unified `entity` table
    nodes = await get_entities_by_ids(session, visited)

    # Fetch all connections among the discovered nodes
    connections_stmt = select(Connection).where(
        col(Connection.source_id).in_(visited) & col(Connection.target_id).in_(visited)
    )
    connections_res = await session.exec(connections_stmt)
    edges = connections_res.all()

    return {"nodes": nodes, "edges": edges}
