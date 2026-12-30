"""Async PostgreSQL connection pool helper using asyncpg."""

import asyncpg


async def create_db_pool(dsn: str, min_size: int = 2, max_size: int = 15) -> asyncpg.Pool:
    return await asyncpg.create_pool(dsn=dsn, min_size=min_size, max_size=max_size)
