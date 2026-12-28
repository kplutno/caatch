import os
from collections.abc import AsyncGenerator
from typing import Any

from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    async_sessionmaker,
    create_async_engine,
)
from sqlmodel.ext.asyncio.session import AsyncSession

DATABASE_URL = os.getenv(
    "DATABASE_URL", "cockroachdb+asyncpg://root@localhost:26257/caatch"
)

SQL_ECHO = os.getenv("SQL_ECHO", "false").lower() == "true"

_engine_kwargs: dict[str, Any] = {
    "echo": SQL_ECHO,
    "future": True,
}
if not DATABASE_URL.startswith("sqlite"):
    _engine_kwargs.update(
        {
            "pool_size": int(os.getenv("DB_POOL_SIZE", "15")),
            "max_overflow": int(os.getenv("DB_MAX_OVERFLOW", "25")),
            "pool_pre_ping": True,
            "pool_recycle": 1800,
        }
    )

engine: AsyncEngine = create_async_engine(DATABASE_URL, **_engine_kwargs)

async_session_factory: async_sessionmaker[AsyncSession] = async_sessionmaker(
    engine,
    class_=AsyncSession,
    expire_on_commit=False,
)


async def get_session() -> AsyncGenerator[AsyncSession, None]:
    async with async_session_factory() as session:
        yield session
