"""Notification Worker — consumes events:orders and logs mock Email/SMS updates."""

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
logger = configure_logging("notification-worker", settings.log_level)

GROUP = settings.notification_consumer_group
CONSUMER = f"notification-{socket.gethostname()}"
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


def _compose_message(event_type: str, payload: dict) -> tuple[str, str]:
    order_id = str(payload.get("order_id", "unknown"))
    short_id = order_id[:8].upper()
    name = payload.get("customer_name", "Customer")
    tracking = payload.get("tracking_number")

    if event_type == "order.paid":
        email_msg = f"Hi {name}, your SY Company order #{short_id} is confirmed and paid. Our warehouse is preparing it now."
        sms_msg = f"SY Company: Order #{short_id} confirmed! Preparing for warehouse packing."
    elif event_type == "order.packed":
        email_msg = f"Hi {name}, your SY Company order #{short_id} has been packed and is awaiting carrier pickup."
        sms_msg = f"SY Company: Order #{short_id} is packed and ready to ship."
    elif event_type == "order.shipped":
        track_text = f" Tracking: {tracking}." if tracking else ""
        email_msg = f"Hi {name}, your SY Company order #{short_id} has shipped!{track_text}"
        sms_msg = f"SY Company: Order #{short_id} shipped!{track_text}"
    elif event_type == "order.delivered":
        email_msg = f"Hi {name}, your SY Company order #{short_id} has been delivered. Thank you for shopping with us!"
        sms_msg = f"SY Company: Order #{short_id} delivered. Enjoy!"
    else:
        email_msg = f"SY Company update for order #{short_id}: {event_type}"
        sms_msg = f"SY Company: Order #{short_id} status event {event_type}"
    return email_msg, sms_msg


async def handle_event(db_pool, fields: dict) -> None:
    event_type = fields.get("event_type", "unknown")
    trace_id = fields.get("trace_id", "-")
    set_trace_id(trace_id)

    payload = json.loads(fields.get("payload", "{}"))
    order_id_str = payload.get("order_id") or fields.get("aggregate_id")
    recipient = payload.get("customer_email") or "customer@sycompany.local"
    order_uuid = UUID(order_id_str) if order_id_str else None

    email_msg, sms_msg = _compose_message(event_type, payload)

    async with db_pool.acquire() as conn:
        await conn.execute(
            """
            INSERT INTO notifications_log (order_id, channel, recipient, event_type, message, trace_id)
            VALUES ($1, 'EMAIL', $2, $3, $4, $5),
                   ($1, 'SMS', $2, $3, $6, $5)
            """,
            order_uuid,
            recipient,
            event_type,
            email_msg,
            trace_id,
            sms_msg,
        )

    logger.info(
        "Dispatched mock EMAIL & SMS notifications",
        extra={
            "extra_data": {
                "order_id": order_id_str,
                "recipient": recipient,
                "event_type": event_type,
                "email_preview": email_msg,
                "sms_preview": sms_msg,
            }
        },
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
            "Notification message processing failed",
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
                "Moved notification message to DLQ after max retries",
                extra={"extra_data": {"msg_id": msg_id, "dlq": settings.orders_dlq_stream}},
            )


async def main() -> None:
    signal.signal(signal.SIGINT, _handle_stop)
    signal.signal(signal.SIGTERM, _handle_stop)

    db_pool = await create_db_pool(settings.database_url, min_size=1, max_size=5)
    r = create_redis_client(settings.redis_url)
    await ensure_consumer_group(r)
    logger.info("Notification Worker started", extra={"extra_data": {"consumer": CONSUMER, "group": GROUP}})

    try:
        while _running:
            try:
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
                logger.exception(f"Notification worker loop error: {exc}")
                await asyncio.sleep(1.0)
    finally:
        await r.aclose()
        await db_pool.close()
        logger.info("Notification Worker stopped")


if __name__ == "__main__":
    asyncio.run(main())
