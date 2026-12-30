"""Async Redis client helper and catalog cache invalidation utilities."""

import redis.asyncio as redis


def create_redis_client(redis_url: str) -> redis.Redis:
    return redis.from_url(redis_url, decode_responses=True)


async def invalidate_catalog_cache(client: redis.Redis, sku: str | None = None) -> int:
    """Invalidate cached catalog list keys and optionally a specific SKU key."""
    deleted = 0
    if sku:
        deleted += await client.delete(f"catalog:product:{sku}")
    keys_to_delete: list[str] = []
    for pattern in ("catalog:list:*", "catalog:products:*"):
        async for key in client.scan_iter(match=pattern):
            keys_to_delete.append(key)
    if keys_to_delete:
        deleted += await client.delete(*keys_to_delete)
    return deleted
