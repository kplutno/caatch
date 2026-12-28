import os
from typing import Annotated

from fastapi import APIRouter, Depends
from sqlmodel.ext.asyncio.session import AsyncSession

from app.database import get_session
from app.services.freshness import recompute_entity_scores

router = APIRouter(prefix="/api")


@router.get("/health")
async def health():
    return {
        "status": "healthy",
        "service": "backend",
        "build_tag": os.getenv("IMAGE_TAG", "local-dev"),
    }


@router.get("/greet")
async def greet(name: str = "World"):
    return {"message": f"Hello, {name}! Welcome to Caatch."}


@router.post("/system/recompute-scores")
async def recompute_scores(
    session: Annotated[AsyncSession, Depends(get_session)],
):
    updated = await recompute_entity_scores(session)
    return {"updated_entities": updated}
