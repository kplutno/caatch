import asyncio
import os
import re
import urllib.parse

from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

_SAFE_DB_NAME_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_-]{0,62}$")


def _redact_db_url(raw_url: str) -> str:
    parsed = urllib.parse.urlparse(raw_url)
    host = parsed.hostname or ""
    port = f":{parsed.port}" if parsed.port else ""
    user = f"{parsed.username}:***@" if parsed.username else ""
    return f"{parsed.scheme}://{user}{host}{port}{parsed.path}"


async def main():
    db_url = os.getenv("DATABASE_URL")
    if not db_url:
        print("DATABASE_URL not set, skipping database initialization script.")
        return

    # Parse the URL to get database name
    parsed = urllib.parse.urlparse(db_url)
    db_name = parsed.path.lstrip("/")
    if not db_name:
        print("No database name found in DATABASE_URL, skipping.")
        return
    if not _SAFE_DB_NAME_RE.match(db_name):
        raise ValueError(f"Unsafe database name rejected: {db_name!r}")

    # Direct to standard system database (defaultdb for CockroachDB)
    system_db = "/defaultdb"

    # Reconstruct the connection URL pointing to the system database
    base_url = urllib.parse.urlunparse(parsed._replace(path=system_db))

    print(
        f"Connecting to base database {_redact_db_url(base_url)} to ensure database '{db_name}' exists..."
    )
    try:
        # Use AUTOCOMMIT isolation level to run DDL outside of a transaction block
        engine = create_async_engine(base_url, isolation_level="AUTOCOMMIT")
        async with engine.connect() as conn:
            await conn.execute(text(f'CREATE DATABASE IF NOT EXISTS "{db_name}"'))
        print(f"Database '{db_name}' created or already exists.")
        await engine.dispose()
    except Exception as e:  # noqa: BLE001
        print(
            f"Database creation check skipped or failed (this is normal if database already exists or credentials limit DDL): {e}"
        )


if __name__ == "__main__":
    asyncio.run(main())
