"""Outbox Publisher Worker — polls PostgreSQL outbox_events and publishes to Redis Streams."""

import asyncio
import json
import signal
from datetime import datetime, timezone

from shared.config import get_settings
from shared.db import create_db_pool
from shared.logging_utils import configure_logging, set_trace_id
from shared.redis_client import create_redis_client

settings = get_settings()
logger = configure_logging("outbox-publisher", settings.log_level)

_running = True


def _handle_stop(*_):
    global _running
    _running = False


async def publish_batch(db_pool, redis_client) -> int:
    published_count = 0
    async with db_pool.acquire() as conn:
        async with conn.transaction():
            rows = await conn.fetch(
                """
                SELECT id, aggregate_type, aggregate_id, event_type, payload, trace_id, created_at
                FROM outbox_events
                WHERE published_at IS NULL
                ORDER BY created_at ASC
                LIMIT $1
                FOR UPDATE SKIP LOCKED
                """,
                settings.outbox_batch_size,
            )

            for row in rows:
                event_id = str(row["id"])
                trace_id = row["trace_id"] or "-"
                set_trace_id(trace_id)

                payload = row["payload"]
                if isinstance(payload, str):
                    payload_str = payload
                else:
                    payload_str = json.dumps(payload, default=str)

                try:
                    stream_msg_id = await redis_client.xadd(
                        settings.orders_stream,
                        {
                            "event_id": event_id,
                            "event_type": row["event_type"],
                            "aggregate_type": row["aggregate_type"],
                            "aggregate_id": str(row["aggregate_id"]),
                            "trace_id": trace_id,
                            "occurred_at": row["created_at"].astimezone(timezone.utc).isoformat()
                            if row["created_at"]
                            else datetime.now(timezone.utc).isoformat(),
                            "payload": payload_str,
                        },
                    )
                    await conn.execute(
                        """
                        UPDATE outbox_events
                        SET published_at = NOW(), attempts = attempts + 1, last_error = NULL
                        WHERE id = $1
                        """,
                        row["id"],
                    )
                    published_count += 1
                    logger.info(
                        "Published outbox event to Redis Stream",
                        extra={
                            "extra_data": {
                                "event_id": event_id,
                                "event_type": row["event_type"],
                                "stream": settings.orders_stream,
                                "stream_msg_id": stream_msg_id,
                            }
                        },
                    )
                except Exception as exc:
                    await conn.execute(
                        """
                        UPDATE outbox_events
                        SET attempts = attempts + 1, last_error = $1
                        WHERE id = $2
                        """,
                        str(exc)[:500],
                        row["id"],
                    )
                    logger.error(
                        "Failed to publish outbox event",
                        extra={"extra_data": {"event_id": event_id, "error": str(exc)}},
                    )
    return published_count


async def main() -> None:
    signal.signal(signal.SIGINT, _handle_stop)
    signal.signal(signal.SIGTERM, _handle_stop)

    db_pool = await create_db_pool(settings.database_url, min_size=1, max_size=5)
    redis_client = create_redis_client(settings.redis_url)
    logger.info(
        "Outbox Publisher started",
        extra={
            "extra_data": {
                "stream": settings.orders_stream,
                "poll_interval_seconds": settings.outbox_poll_interval_seconds,
            }
        },
    )

    try:
        while _running:
            try:
                count = await publish_batch(db_pool, redis_client)
                if count == 0:
                    await asyncio.sleep(settings.outbox_poll_interval_seconds)
            except Exception as exc:
                logger.exception(f"Outbox poll loop error: {exc}")
                await asyncio.sleep(settings.outbox_poll_interval_seconds)
    finally:
        await redis_client.aclose()
        await db_pool.close()
        logger.info("Outbox Publisher stopped")


if __name__ == "__main__":
    asyncio.run(main())
