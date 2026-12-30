"""SY Company Warehouse Service — Fulfillment transitions, restocking, pipeline health."""

import json
import uuid
from contextlib import asynccontextmanager
from typing import Optional
from uuid import UUID

import asyncpg
from fastapi import FastAPI, HTTPException, Query, Request, Response
from fastapi.middleware.cors import CORSMiddleware

from shared.config import get_settings
from shared.db import create_db_pool
from shared.logging_utils import configure_logging, get_trace_id, new_trace_id, set_trace_id
from shared.redis_client import create_redis_client, invalidate_catalog_cache
from shared.schemas import (
    ALLOWED_WAREHOUSE_TRANSITIONS,
    InvoiceSummary,
    OrderItemOut,
    OrderResponse,
    OrderStatus,
    OutboxEventSummary,
    PaymentOut,
    PipelineHealthResponse,
    ProductOut,
    RestockRequest,
    RestockResponse,
    UpdateOrderStatusRequest,
    WarehouseStatus,
)

settings = get_settings()
logger = configure_logging("warehouse-service", settings.log_level)


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.db = await create_db_pool(settings.database_url)
    app.state.redis = create_redis_client(settings.redis_url)
    logger.info("Warehouse Service started")
    try:
        yield
    finally:
        await app.state.redis.aclose()
        await app.state.db.close()
        logger.info("Warehouse Service stopped")


app = FastAPI(title="SY Company — Warehouse Service", version="1.0.0", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.cors_origin_list,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
    expose_headers=["X-Trace-ID"],
)


@app.middleware("http")
async def trace_middleware(request: Request, call_next):
    trace_id = request.headers.get("X-Trace-ID") or new_trace_id()
    set_trace_id(trace_id)
    response = await call_next(request)
    response.headers["X-Trace-ID"] = trace_id
    return response


async def _build_order_response(conn: asyncpg.Connection, order_row: asyncpg.Record) -> OrderResponse:
    order_id = order_row["id"]
    item_rows = await conn.fetch(
        """
        SELECT sku, product_name, quantity, unit_price_cents, line_total_cents
        FROM order_items WHERE order_id = $1 ORDER BY sku ASC
        """,
        order_id,
    )
    payment_row = await conn.fetchrow(
        """
        SELECT id, provider, provider_ref, amount_cents, status, failure_reason, processed_at
        FROM payments WHERE order_id = $1 ORDER BY processed_at DESC LIMIT 1
        """,
        order_id,
    )
    invoice_row = await conn.fetchrow(
        "SELECT invoice_number, generated_at, invoice_json FROM invoices WHERE order_id = $1",
        order_id,
    )
    invoice = None
    if invoice_row:
        inv_data = invoice_row["invoice_json"]
        if isinstance(inv_data, str):
            inv_data = json.loads(inv_data)
        invoice = InvoiceSummary(
            invoice_number=invoice_row["invoice_number"],
            generated_at=invoice_row["generated_at"],
            invoice_json=inv_data,
        )
    return OrderResponse(
        id=order_row["id"],
        customer_name=order_row["customer_name"],
        customer_email=order_row["customer_email"],
        shipping_address=order_row["shipping_address"],
        status=OrderStatus(order_row["status"]),
        warehouse_status=WarehouseStatus(order_row["warehouse_status"]),
        total_cents=order_row["total_cents"],
        currency=order_row["currency"],
        tracking_number=order_row["tracking_number"],
        failure_reason=order_row["failure_reason"],
        trace_id=order_row["trace_id"],
        items=[OrderItemOut(**dict(r)) for r in item_rows],
        payment=PaymentOut(**dict(payment_row)) if payment_row else None,
        invoice=invoice,
        created_at=order_row["created_at"],
        updated_at=order_row["updated_at"],
    )


@app.get("/health")
async def health():
    db_ok = True
    redis_ok = True
    try:
        async with app.state.db.acquire() as conn:
            await conn.fetchval("SELECT 1")
    except Exception:
        db_ok = False
    try:
        await app.state.redis.ping()
    except Exception:
        redis_ok = False
    status_code = 200 if (db_ok and redis_ok) else 503
    return Response(
        content=json.dumps(
            {"service": "warehouse-service", "status": "ok" if status_code == 200 else "degraded", "db": db_ok, "redis": redis_ok}
        ),
        media_type="application/json",
        status_code=status_code,
    )


@app.get("/warehouse/orders", response_model=list[OrderResponse])
async def list_warehouse_orders(
    status: Optional[str] = Query(default=None, description="Filter by order status or 'ACTIVE'"),
    limit: int = Query(default=50, ge=1, le=200),
):
    async with app.state.db.acquire() as conn:
        if status and status.upper() == "ACTIVE":
            rows = await conn.fetch(
                """
                SELECT * FROM orders
                WHERE status IN ('PAID', 'PACKED', 'SHIPPED')
                ORDER BY created_at DESC
                LIMIT $1
                """,
                limit,
            )
        elif status and status.upper() != "ALL":
            rows = await conn.fetch(
                """
                SELECT * FROM orders
                WHERE status = $1
                ORDER BY created_at DESC
                LIMIT $2
                """,
                status.upper(),
                limit,
            )
        else:
            rows = await conn.fetch(
                "SELECT * FROM orders ORDER BY created_at DESC LIMIT $1",
                limit,
            )
        return [await _build_order_response(conn, row) for row in rows]


@app.patch("/warehouse/orders/{order_id}/status", response_model=OrderResponse)
async def update_order_status(order_id: UUID, body: UpdateOrderStatusRequest):
    trace_id = get_trace_id()
    target = body.status

    async with app.state.db.acquire() as conn:
        async with conn.transaction():
            order_row = await conn.fetchrow(
                "SELECT * FROM orders WHERE id = $1 FOR UPDATE",
                order_id,
            )
            if not order_row:
                raise HTTPException(status_code=404, detail=f"Order '{order_id}' not found")

            current = OrderStatus(order_row["status"])
            expected_next = ALLOWED_WAREHOUSE_TRANSITIONS.get(current)
            if expected_next != target:
                raise HTTPException(
                    status_code=409,
                    detail=f"Invalid transition from '{current.value}' to '{target.value}'. "
                           f"Allowed next status: '{expected_next.value if expected_next else 'NONE'}'.",
                )

            tracking_number = body.tracking_number or order_row["tracking_number"]
            if target == OrderStatus.SHIPPED and not tracking_number:
                tracking_number = f"SY-{uuid.uuid4().hex[:10].upper()}"

            updated_row = await conn.fetchrow(
                """
                UPDATE orders
                SET status = $1,
                    warehouse_status = $1,
                    tracking_number = $2,
                    updated_at = NOW()
                WHERE id = $3
                RETURNING *
                """,
                target.value,
                tracking_number,
                order_id,
            )

            event_type = f"order.{target.value.lower()}"
            event_payload = {
                "order_id": str(order_id),
                "customer_name": updated_row["customer_name"],
                "customer_email": updated_row["customer_email"],
                "previous_status": current.value,
                "new_status": target.value,
                "tracking_number": tracking_number,
                "total_cents": updated_row["total_cents"],
            }
            await conn.execute(
                """
                INSERT INTO outbox_events (aggregate_type, aggregate_id, event_type, payload, trace_id)
                VALUES ('order', $1, $2, $3::jsonb, $4)
                """,
                order_id,
                event_type,
                json.dumps(event_payload),
                trace_id,
            )

            logger.info(
                "Warehouse advanced order status",
                extra={
                    "extra_data": {
                        "order_id": str(order_id),
                        "from": current.value,
                        "to": target.value,
                        "tracking_number": tracking_number,
                    }
                },
            )
            return await _build_order_response(conn, updated_row)


@app.get("/warehouse/inventory", response_model=list[ProductOut])
async def list_inventory(low_stock_only: bool = Query(default=False)):
    async with app.state.db.acquire() as conn:
        if low_stock_only:
            rows = await conn.fetch(
                """
                SELECT id, sku, name, description, category, price_cents,
                       stock_quantity, low_stock_threshold, image_url, is_active,
                       created_at, updated_at
                FROM products
                WHERE stock_quantity <= low_stock_threshold
                ORDER BY stock_quantity ASC, name ASC
                """
            )
        else:
            rows = await conn.fetch(
                """
                SELECT id, sku, name, description, category, price_cents,
                       stock_quantity, low_stock_threshold, image_url, is_active,
                       created_at, updated_at
                FROM products
                ORDER BY (stock_quantity <= low_stock_threshold) DESC, stock_quantity ASC, name ASC
                """
            )
        return [ProductOut(**dict(r)) for r in rows]


@app.post("/warehouse/inventory/restock", response_model=RestockResponse)
async def restock_inventory(body: RestockRequest):
    sku = body.sku.strip().upper()
    async with app.state.db.acquire() as conn:
        async with conn.transaction():
            row = await conn.fetchrow(
                "SELECT id, sku, stock_quantity FROM products WHERE UPPER(sku) = $1 FOR UPDATE",
                sku,
            )
            if not row:
                raise HTTPException(status_code=404, detail=f"Product with SKU '{sku}' not found")

            prev_stock = row["stock_quantity"]
            new_stock = prev_stock + body.quantity
            await conn.execute(
                "UPDATE products SET stock_quantity = $1, updated_at = NOW() WHERE id = $2",
                new_stock,
                row["id"],
            )

    deleted_keys = 0
    cache_invalidated = False
    try:
        deleted_keys = await invalidate_catalog_cache(app.state.redis, sku)
        cache_invalidated = True
    except Exception as exc:
        logger.warning(f"Redis invalidation failed after restock: {exc}")

    logger.info(
        "Inventory restocked",
        extra={
            "extra_data": {
                "sku": sku,
                "previous_stock": prev_stock,
                "added": body.quantity,
                "new_stock": new_stock,
                "cache_keys_deleted": deleted_keys,
            }
        },
    )
    return RestockResponse(
        sku=sku,
        previous_stock=prev_stock,
        added_quantity=body.quantity,
        new_stock=new_stock,
        cache_invalidated=cache_invalidated,
    )


@app.get("/warehouse/pipeline/health", response_model=PipelineHealthResponse)
async def pipeline_health():
    async with app.state.db.acquire() as conn:
        outbox_pending = await conn.fetchval(
            "SELECT COUNT(*) FROM outbox_events WHERE published_at IS NULL"
        )
        outbox_published = await conn.fetchval(
            "SELECT COUNT(*) FROM outbox_events WHERE published_at IS NOT NULL"
        )
        invoices_generated = await conn.fetchval("SELECT COUNT(*) FROM invoices")
        notifications_sent = await conn.fetchval("SELECT COUNT(*) FROM notifications_log")
        recent_rows = await conn.fetch(
            """
            SELECT id, aggregate_type, aggregate_id, event_type, trace_id,
                   attempts, last_error, created_at, published_at
            FROM outbox_events
            ORDER BY created_at DESC
            LIMIT 15
            """
        )

    stream_len = 0
    dlq_len = 0
    fulfillment_lag = None
    notification_lag = None
    recent_dlq: list[dict] = []

    try:
        stream_len = await app.state.redis.xlen(settings.orders_stream)
    except Exception:
        pass

    try:
        dlq_len = await app.state.redis.xlen(settings.orders_dlq_stream)
        if dlq_len > 0:
            entries = await app.state.redis.xrevrange(settings.orders_dlq_stream, count=10)
            recent_dlq = [{"id": msg_id, **fields} for msg_id, fields in entries]
    except Exception:
        pass

    try:
        groups = await app.state.redis.xinfo_groups(settings.orders_stream)
        for g in groups:
            name = g.get("name")
            if name == settings.fulfillment_consumer_group:
                fulfillment_lag = g.get("lag")
            elif name == settings.notification_consumer_group:
                notification_lag = g.get("lag")
    except Exception:
        pass

    return PipelineHealthResponse(
        outbox_pending=outbox_pending or 0,
        outbox_published=outbox_published or 0,
        orders_stream_length=stream_len,
        dlq_stream_length=dlq_len,
        fulfillment_group_lag=fulfillment_lag,
        notification_group_lag=notification_lag,
        invoices_generated=invoices_generated or 0,
        notifications_sent=notifications_sent or 0,
        recent_outbox_events=[OutboxEventSummary(**dict(r)) for r in recent_rows],
        recent_dlq_messages=recent_dlq,
    )


@app.get("/warehouse/notifications")
async def list_notifications(limit: int = Query(default=25, ge=1, le=100)):
    async with app.state.db.acquire() as conn:
        rows = await conn.fetch(
            """
            SELECT id, order_id, channel, recipient, event_type, message, trace_id, created_at
            FROM notifications_log
            ORDER BY created_at DESC
            LIMIT $1
            """,
            limit,
        )
        return [dict(r) for r in rows]
