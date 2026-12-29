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
    _connect_timeout = float(os.getenv("DB_CONNECT_TIMEOUT", "5.0"))
    _command_timeout = float(os.getenv("DB_COMMAND_TIMEOUT", "12.0"))
    _statement_timeout_ms = int(os.getenv("DB_STATEMENT_TIMEOUT_MS", "10000"))
    _lock_timeout_ms = int(os.getenv("DB_LOCK_TIMEOUT_MS", "4000"))
    _idle_in_tx_timeout_ms = int(os.getenv("DB_IDLE_IN_TX_TIMEOUT_MS", "15000"))
    _engine_kwargs.update(
        {
            "pool_size": int(os.getenv("DB_POOL_SIZE", "8")),
            "max_overflow": int(os.getenv("DB_MAX_OVERFLOW", "8")),
            "pool_timeout": float(os.getenv("DB_POOL_TIMEOUT", "5.0")),
            "pool_pre_ping": True,
            "pool_recycle": 1800,
            "connect_args": {
                "timeout": _connect_timeout,
                "command_timeout": _command_timeout,
                "server_settings": {
                    "application_name": "caatch-backend",
                    "statement_timeout": str(_statement_timeout_ms),
                    "lock_timeout": str(_lock_timeout_ms),
                    "idle_in_transaction_session_timeout": str(_idle_in_tx_timeout_ms),
                },
            },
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
