"""Fulfillment Worker — consumes events:orders, generates invoice, queues warehouse picking."""

import asyncio
import json
import signal
import socket
from datetime import datetime, timezone
from uuid import UUID

import redis.asyncio as redis

from shared.config import get_settings
from shared.db import create_db_pool
from shared.logging_utils import configure_logging, set_trace_id
from shared.redis_client import create_redis_client

settings = get_settings()
logger = configure_logging("fulfillment-worker", settings.log_level)

GROUP = settings.fulfillment_consumer_group
CONSUMER = f"fulfillment-{socket.gethostname()}"
_running = True


def _handle_stop(*_):
    global _running
    _running = False


async def ensure_consumer_group(r: redis.Redis) -> None:
    try:
        await r.xgroup_create(settings.orders_stream, GROUP, id="0", mkstream=True)
        logger.info("Created Redis consumer group", extra={"extra_data": {"group": GROUP, "stream": settings.orders_stream}})
    except redis.ResponseError as exc:
        if "BUSYGROUP" not in str(exc):
            raise


async def handle_event(db_pool, fields: dict) -> None:
    event_type = fields.get("event_type", "")
    trace_id = fields.get("trace_id", "-")
    set_trace_id(trace_id)

    if event_type != "order.paid":
        logger.info(
            "Skipping non-paid event in fulfillment worker",
            extra={"extra_data": {"event_type": event_type}},
        )
        return

    payload = json.loads(fields.get("payload", "{}"))
    order_id_str = payload.get("order_id") or fields.get("aggregate_id")
    if not order_id_str:
        raise ValueError("Event missing order_id")

    order_id = UUID(order_id_str)
    invoice_number = f"INV-{datetime.now(timezone.utc).strftime('%Y%m%d')}-{order_id_str[:8].upper()}"

    invoice_doc = {
        "invoice_number": invoice_number,
        "issued_by": "SY Company Automated Fulfillment",
        "issued_at": datetime.now(timezone.utc).isoformat(),
        "order_id": order_id_str,
        "customer_name": payload.get("customer_name"),
        "customer_email": payload.get("customer_email"),
        "shipping_address": payload.get("shipping_address"),
        "payment_ref": payload.get("payment_ref"),
        "currency": payload.get("currency", "USD"),
        "total_cents": payload.get("total_cents", 0),
        "items": payload.get("items", []),
    }

    async with db_pool.acquire() as conn:
        async with conn.transaction():
            await conn.execute(
                """
                INSERT INTO invoices (order_id, invoice_number, invoice_json)
                VALUES ($1, $2, $3::jsonb)
                ON CONFLICT (order_id) DO NOTHING
                """,
                order_id,
                invoice_number,
                json.dumps(invoice_doc),
            )
            await conn.execute(
                """
                UPDATE orders
                SET warehouse_status = CASE
                    WHEN warehouse_status = 'NOT_QUEUED' THEN 'QUEUED'
                    ELSE warehouse_status
                END,
                updated_at = NOW()
                WHERE id = $1
                """,
                order_id,
            )

    logger.info(
        "Generated invoice and queued order for warehouse picking",
        extra={"extra_data": {"order_id": order_id_str, "invoice_number": invoice_number}},
    )


async def process_with_retry(db_pool, r: redis.Redis, msg_id: str, fields: dict) -> None:
    retry_key = f"retry:{GROUP}:{msg_id}"
    try:
        await handle_event(db_pool, fields)
        await r.xack(settings.orders_stream, GROUP, msg_id)
        await r.delete(retry_key)
    except Exception as exc:
        attempts = await r.incr(retry_key)
        await r.expire(retry_key, 86400)
        logger.warning(
            "Fulfillment message processing failed",
            extra={"extra_data": {"msg_id": msg_id, "attempts": attempts, "max_retries": settings.max_stream_retries, "error": str(exc)}},
        )
        if attempts >= settings.max_stream_retries:
            await r.xadd(
                settings.orders_dlq_stream,
                {
                    "source_stream": settings.orders_stream,
                    "consumer_group": GROUP,
                    "original_msg_id": msg_id,
                    "attempts": str(attempts),
                    "error": str(exc)[:500],
                    "failed_at": datetime.now(timezone.utc).isoformat(),
                    **{k: str(v) for k, v in fields.items()},
                },
            )
            await r.xack(settings.orders_stream, GROUP, msg_id)
            await r.delete(retry_key)
            logger.error(
                "Moved message to DLQ after max retries",
                extra={"extra_data": {"msg_id": msg_id, "dlq": settings.orders_dlq_stream}},
            )


async def main() -> None:
    signal.signal(signal.SIGINT, _handle_stop)
    signal.signal(signal.SIGTERM, _handle_stop)

    db_pool = await create_db_pool(settings.database_url, min_size=1, max_size=5)
    r = create_redis_client(settings.redis_url)
    await ensure_consumer_group(r)
    logger.info("Fulfillment Worker started", extra={"extra_data": {"consumer": CONSUMER, "group": GROUP}})

    try:
        while _running:
            try:
                # Re-process pending messages first (for retries), then read new ones
                streams = await r.xreadgroup(
                    groupname=GROUP,
                    consumername=CONSUMER,
                    streams={settings.orders_stream: ">"},
                    count=10,
                    block=2000,
                )
                if not streams:
                    pending = await r.xreadgroup(
                        groupname=GROUP,
                        consumername=CONSUMER,
                        streams={settings.orders_stream: "0"},
                        count=10,
                    )
                    streams = pending or []

                for _, messages in streams:
                    for msg_id, fields in messages:
                        if fields:
                            await process_with_retry(db_pool, r, msg_id, fields)
            except Exception as exc:
                logger.exception(f"Fulfillment worker loop error: {exc}")
                await asyncio.sleep(1.0)
    finally:
        await r.aclose()
        await db_pool.close()
        logger.info("Fulfillment Worker stopped")


if __name__ == "__main__":
    asyncio.run(main())
