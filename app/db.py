"""PostgreSQL async connection pool and schema bootstrap."""

import pathlib
from typing import Optional

import asyncpg

from app.config import settings

_pool: Optional[asyncpg.Pool] = None


async def init_db_pool() -> asyncpg.Pool:
    """Initialize the asyncpg connection pool and ensure schema exists."""
    global _pool
    if _pool is not None:
        return _pool

    _pool = await asyncpg.create_pool(
        dsn=settings.database_url,
        min_size=settings.db_pool_min,
        max_size=settings.db_pool_max,
        command_timeout=15.0,
    )
    schema_path = pathlib.Path(__file__).resolve().parent.parent / "db" / "schema.sql"
    schema_sql = schema_path.read_text(encoding="utf-8")
    async with _pool.acquire() as conn:
        # Advisory lock prevents race on DDL if both replicas boot simultaneously.
        await conn.execute("SELECT pg_advisory_lock(88442211)")
        try:
            await conn.execute(schema_sql)
        finally:
            await conn.execute("SELECT pg_advisory_unlock(88442211)")
    return _pool


async def close_db_pool() -> None:
    """Close the asyncpg connection pool cleanly."""
    global _pool
    if _pool is not None:
        await _pool.close()
        _pool = None


def get_pool() -> asyncpg.Pool:
    """Return active DB pool."""
    if _pool is None:
        raise RuntimeError("Database pool is not initialized")
    return _pool
