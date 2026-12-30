"""SY Company Order Service — Sync checkout, row locking, idempotency, transactional outbox."""

import asyncio
import hashlib
import json
import random
import uuid
from contextlib import asynccontextmanager
from typing import Optional
from uuid import UUID

import asyncpg
from fastapi import FastAPI, Header, HTTPException, Query, Request, Response
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse

from shared.config import get_settings
from shared.db import create_db_pool
from shared.logging_utils import configure_logging, get_trace_id, new_trace_id, set_trace_id
from shared.rate_limiter import SlidingWindowRateLimiter
from shared.redis_client import create_redis_client, invalidate_catalog_cache
from shared.schemas import (
    CreateOrderRequest,
    InvoiceSummary,
    OrderItemOut,
    OrderResponse,
    OrderStatus,
    PaymentOut,
    WarehouseStatus,
)

settings = get_settings()
logger = configure_logging("order-service", settings.log_level)


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.db = await create_db_pool(settings.database_url, min_size=4, max_size=25)
    app.state.redis = create_redis_client(settings.redis_url)
    app.state.rate_limiter = SlidingWindowRateLimiter(
        redis_client=app.state.redis,
        logger=logger,
        key_prefix="ratelimit:orders",
        max_requests=settings.order_rate_limit_max,
        window_seconds=settings.order_rate_limit_window_sec,
        enabled=settings.rate_limit_enabled,
    )
    logger.info(
        "Order Service started",
        extra={
            "extra_data": {
                "payment_success_rate": settings.payment_success_rate,
                "payment_delay_ms": settings.payment_delay_ms,
                "rate_limit_enabled": settings.rate_limit_enabled,
                "order_rate_limit_max": settings.order_rate_limit_max,
                "order_rate_limit_window_sec": settings.order_rate_limit_window_sec,
            }
        },
    )
    try:
        yield
    finally:
        await app.state.redis.aclose()
        await app.state.db.close()
        logger.info("Order Service stopped")


app = FastAPI(title="SY Company — Order Service", version="1.0.0", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.cors_origin_list,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
    expose_headers=["X-Trace-ID", "X-Idempotent-Replay", "X-RateLimit-Limit", "X-RateLimit-Remaining", "Retry-After"],
)


@app.middleware("http")
async def trace_middleware(request: Request, call_next):
    trace_id = request.headers.get("X-Trace-ID") or new_trace_id()
    set_trace_id(trace_id)
    response = await call_next(request)
    response.headers["X-Trace-ID"] = trace_id
    return response


def _hash_request(payload: CreateOrderRequest) -> str:
    canonical = json.dumps(payload.model_dump(mode="json"), sort_keys=True)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


async def _simulate_payment(mock_outcome: Optional[str]) -> tuple[bool, Optional[str], Optional[str]]:
    """Run mock payment gateway check with configurable delay and success rate."""
    if settings.payment_delay_ms > 0:
        await asyncio.sleep(settings.payment_delay_ms / 1000.0)

    if mock_outcome == "success":
        return True, f"pay_{uuid.uuid4().hex[:14]}", None
    if mock_outcome == "fail":
        return False, None, "Card declined (simulated payment failure)"

    succeeded = random.random() < settings.payment_success_rate
    if succeeded:
        return True, f"pay_{uuid.uuid4().hex[:14]}", None
    return False, None, "Insufficient funds or card declined by mock payment gateway"


async def _build_order_response(conn: asyncpg.Connection, order_row: asyncpg.Record) -> OrderResponse:
    order_id = order_row["id"]
    item_rows = await conn.fetch(
        """
        SELECT sku, product_name, quantity, unit_price_cents, line_total_cents
        FROM order_items
        WHERE order_id = $1
        ORDER BY sku ASC
        """,
        order_id,
    )
    payment_row = await conn.fetchrow(
        """
        SELECT id, provider, provider_ref, amount_cents, status, failure_reason, processed_at
        FROM payments
        WHERE order_id = $1
        ORDER BY processed_at DESC
        LIMIT 1
        """,
        order_id,
    )
    invoice_row = await conn.fetchrow(
        """
        SELECT invoice_number, generated_at, invoice_json
        FROM invoices
        WHERE order_id = $1
        """,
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
            {"service": "order-service", "status": "ok" if status_code == 200 else "degraded", "db": db_ok, "redis": redis_ok}
        ),
        media_type="application/json",
        status_code=status_code,
    )


def _extract_rate_limit_identifier(request: Request, payload: CreateOrderRequest) -> str:
    """Prefer customer_email from the validated payload; fall back to client IP."""
    if payload.customer_email:
        return str(payload.customer_email).strip().lower()
    forwarded_for = request.headers.get("X-Forwarded-For")
    if forwarded_for:
        return forwarded_for.split(",")[0].strip()
    if request.client and request.client.host:
        return request.client.host
    return "unknown"


@app.post("/orders", response_model=OrderResponse)
async def create_order(
    request: Request,
    payload: CreateOrderRequest,
    idempotency_key: Optional[str] = Header(default=None, alias="Idempotency-Key"),
):
    if not idempotency_key or not idempotency_key.strip():
        raise HTTPException(
            status_code=400,
            detail="Missing required 'Idempotency-Key' header.",
        )

    idem_key = idempotency_key.strip()
    req_hash = _hash_request(payload)
    trace_id = get_trace_id()

    # Enforce Redis sliding-window rate limit BEFORE opening any PostgreSQL connection,
    # transaction, or SELECT ... FOR UPDATE row lock. Malformed JSON payloads are already
    # rejected by FastAPI/Pydantic before reaching here, so they do not consume quota.
    # (Idempotency replays are also rate-limited at the edge here so retry storms cannot
    # saturate PostgreSQL connections with repeated idempotency_keys lookups.)
    rl_identifier = _extract_rate_limit_identifier(request, payload)
    rl_result = await app.state.rate_limiter.check(rl_identifier)
    rate_limit_headers = {
        "X-RateLimit-Limit": str(rl_result.limit),
        "X-RateLimit-Remaining": str(rl_result.remaining),
        "X-Trace-ID": trace_id,
    }
    if not rl_result.allowed:
        return JSONResponse(
            status_code=429,
            content={
                "detail": "Rate limit exceeded. Try again later.",
                "retry_after_seconds": rl_result.retry_after_seconds,
                "trace_id": trace_id,
            },
            headers={
                **rate_limit_headers,
                "Retry-After": str(rl_result.retry_after_seconds),
            },
        )

    # Aggregate duplicate SKUs in the same request cleanly
    qty_by_sku: dict[str, int] = {}
    for item in payload.items:
        sku = item.sku.strip().upper()
        qty_by_sku[sku] = qty_by_sku.get(sku, 0) + item.quantity
    sorted_skus = sorted(qty_by_sku.keys())

    # 1. Check / reserve Idempotency-Key
    async with app.state.db.acquire() as conn:
        existing_idem = await conn.fetchrow(
            "SELECT status, response_status, response_body, request_hash FROM idempotency_keys WHERE idempotency_key = $1",
            idem_key,
        )
        if existing_idem:
            if existing_idem["status"] == "COMPLETED" and existing_idem["response_body"] is not None:
                body = existing_idem["response_body"]
                if isinstance(body, str):
                    body = json.loads(body)
                return JSONResponse(
                    status_code=existing_idem["response_status"],
                    content=body,
                    headers={**rate_limit_headers, "X-Idempotent-Replay": "true"},
                )
            raise HTTPException(
                status_code=409,
                detail="An order request with this Idempotency-Key is currently in progress.",
            )

        try:
            await conn.execute(
                """
                INSERT INTO idempotency_keys (idempotency_key, request_hash, status)
                VALUES ($1, $2, 'IN_PROGRESS')
                """,
                idem_key,
                req_hash,
            )
        except asyncpg.UniqueViolationError:
            raise HTTPException(
                status_code=409,
                detail="An order request with this Idempotency-Key is already being processed.",
            )

    # 2. Execute synchronous checkout inside an ACID transaction with row-level locks
    order_id: Optional[UUID] = None
    locked_products: list[asyncpg.Record] = []
    affected_skus: list[str] = []

    try:
        async with app.state.db.acquire() as conn:
            async with conn.transaction():
                # Lock inventory rows in sorted SKU order to prevent deadlocks & overselling
                locked_products = await conn.fetch(
                    """
                    SELECT id, sku, name, price_cents, stock_quantity
                    FROM products
                    WHERE UPPER(sku) = ANY($1) AND is_active = TRUE
                    ORDER BY sku ASC
                    FOR UPDATE
                    """,
                    sorted_skus,
                )

                product_map = {row["sku"].upper(): row for row in locked_products}
                missing = [sku for sku in sorted_skus if sku not in product_map]
                if missing:
                    raise HTTPException(
                        status_code=404,
                        detail=f"Product SKU(s) not found: {', '.join(missing)}",
                    )

                total_cents = 0
                order_lines = []
                for sku in sorted_skus:
                    prod = product_map[sku]
                    qty = qty_by_sku[sku]
                    if prod["stock_quantity"] < qty:
                        raise HTTPException(
                            status_code=409,
                            detail=f"Insufficient stock for {prod['sku']}: requested {qty}, available {prod['stock_quantity']}",
                        )
                    line_total = prod["price_cents"] * qty
                    total_cents += line_total
                    order_lines.append((prod, qty, line_total))

                # Decrement inventory
                for prod, qty, _ in order_lines:
                    await conn.execute(
                        """
                        UPDATE products
                        SET stock_quantity = stock_quantity - $1, updated_at = NOW()
                        WHERE id = $2
                        """,
                        qty,
                        prod["id"],
                    )
                    affected_skus.append(prod["sku"])

                # Create order in PENDING_PAYMENT
                order_row = await conn.fetchrow(
                    """
                    INSERT INTO orders (customer_name, customer_email, shipping_address, status, total_cents, trace_id)
                    VALUES ($1, $2, $3, 'PENDING_PAYMENT', $4, $5)
                    RETURNING *
                    """,
                    payload.customer_name.strip(),
                    payload.customer_email,
                    payload.shipping_address.strip(),
                    total_cents,
                    trace_id,
                )
                order_id = order_row["id"]

                # Insert order_items
                for prod, qty, line_total in order_lines:
                    await conn.execute(
                        """
                        INSERT INTO order_items (order_id, product_id, sku, product_name, quantity, unit_price_cents, line_total_cents)
                        VALUES ($1, $2, $3, $4, $5, $6, $7)
                        """,
                        order_id,
                        prod["id"],
                        prod["sku"],
                        prod["name"],
                        qty,
                        prod["price_cents"],
                        line_total,
                    )

                # 3. Synchronous mock payment check
                paid_ok, provider_ref, failure_reason = await _simulate_payment(payload.mock_payment_outcome)

                if paid_ok:
                    order_row = await conn.fetchrow(
                        """
                        UPDATE orders
                        SET status = 'PAID', updated_at = NOW()
                        WHERE id = $1
                        RETURNING *
                        """,
                        order_id,
                    )
                    await conn.execute(
                        """
                        INSERT INTO payments (order_id, provider, provider_ref, amount_cents, status)
                        VALUES ($1, 'mock-pay', $2, $3, 'SUCCEEDED')
                        """,
                        order_id,
                        provider_ref,
                        total_cents,
                    )

                    event_payload = {
                        "order_id": str(order_id),
                        "customer_name": payload.customer_name.strip(),
                        "customer_email": str(payload.customer_email),
                        "shipping_address": payload.shipping_address.strip(),
                        "total_cents": total_cents,
                        "currency": "USD",
                        "payment_ref": provider_ref,
                        "items": [
                            {
                                "sku": prod["sku"],
                                "product_name": prod["name"],
                                "quantity": qty,
                                "unit_price_cents": prod["price_cents"],
                                "line_total_cents": line_total,
                            }
                            for prod, qty, line_total in order_lines
                        ],
                    }

                    # Transactional Outbox insert in the SAME commit
                    await conn.execute(
                        """
                        INSERT INTO outbox_events (aggregate_type, aggregate_id, event_type, payload, trace_id)
                        VALUES ('order', $1, 'order.paid', $2::jsonb, $3)
                        """,
                        order_id,
                        json.dumps(event_payload),
                        trace_id,
                    )

                    response_model = await _build_order_response(conn, order_row)
                    response_dict = response_model.model_dump(mode="json")
                    http_status = 201

                    await conn.execute(
                        """
                        UPDATE idempotency_keys
                        SET status = 'COMPLETED', response_status = $1, response_body = $2::jsonb, updated_at = NOW()
                        WHERE idempotency_key = $3
                        """,
                        http_status,
                        json.dumps(response_dict),
                        idem_key,
                    )
                    logger.info(
                        "Order created and paid",
                        extra={"extra_data": {"order_id": str(order_id), "total_cents": total_cents, "skus": affected_skus}},
                    )
                else:
                    # Restore decremented inventory
                    for prod, qty, _ in order_lines:
                        await conn.execute(
                            """
                            UPDATE products
                            SET stock_quantity = stock_quantity + $1, updated_at = NOW()
                            WHERE id = $2
                            """,
                            qty,
                            prod["id"],
                        )
                    order_row = await conn.fetchrow(
                        """
                        UPDATE orders
                        SET status = 'CANCELLED', failure_reason = $1, updated_at = NOW()
                        WHERE id = $2
                        RETURNING *
                        """,
                        failure_reason,
                        order_id,
                    )
                    await conn.execute(
                        """
                        INSERT INTO payments (order_id, provider, provider_ref, amount_cents, status, failure_reason)
                        VALUES ($1, 'mock-pay', NULL, $2, 'FAILED', $3)
                        """,
                        order_id,
                        total_cents,
                        failure_reason,
                    )

                    response_model = await _build_order_response(conn, order_row)
                    response_dict = response_model.model_dump(mode="json")
                    http_status = 402

                    await conn.execute(
                        """
                        UPDATE idempotency_keys
                        SET status = 'COMPLETED', response_status = $1, response_body = $2::jsonb, updated_at = NOW()
                        WHERE idempotency_key = $3
                        """,
                        http_status,
                        json.dumps(response_dict),
                        idem_key,
                    )
                    logger.warning(
                        "Order payment failed; stock restored",
                        extra={"extra_data": {"order_id": str(order_id), "reason": failure_reason}},
                    )

    except HTTPException as exc:
        # Clean up IN_PROGRESS key so caller can retry cleanly on validation/stock errors
        async with app.state.db.acquire() as conn:
            await conn.execute("DELETE FROM idempotency_keys WHERE idempotency_key = $1 AND status = 'IN_PROGRESS'", idem_key)
        raise exc
    except Exception as exc:
        async with app.state.db.acquire() as conn:
            await conn.execute("DELETE FROM idempotency_keys WHERE idempotency_key = $1 AND status = 'IN_PROGRESS'", idem_key)
        logger.exception("Unexpected error during checkout")
        raise HTTPException(status_code=500, detail=f"Checkout failed: {str(exc)}")

    # Invalidate Redis catalog cache so updated stock reflects immediately
    if affected_skus and http_status == 201:
        try:
            for sku in affected_skus:
                await invalidate_catalog_cache(app.state.redis, sku)
        except Exception as exc:
            logger.warning(f"Failed to invalidate catalog cache: {exc}")

    return JSONResponse(status_code=http_status, content=response_dict, headers=rate_limit_headers)


@app.get("/orders", response_model=list[OrderResponse])
async def list_orders(
    email: Optional[str] = Query(default=None, max_length=200),
    limit: int = Query(default=25, ge=1, le=100),
):
    async with app.state.db.acquire() as conn:
        if email:
            rows = await conn.fetch(
                """
                SELECT * FROM orders
                WHERE LOWER(customer_email) = LOWER($1)
                ORDER BY created_at DESC
                LIMIT $2
                """,
                email.strip(),
                limit,
            )
        else:
            rows = await conn.fetch(
                "SELECT * FROM orders ORDER BY created_at DESC LIMIT $1",
                limit,
            )
        return [await _build_order_response(conn, row) for row in rows]


@app.get("/orders/{order_id}", response_model=OrderResponse)
async def get_order(order_id: UUID):
    async with app.state.db.acquire() as conn:
        row = await conn.fetchrow("SELECT * FROM orders WHERE id = $1", order_id)
        if not row:
            raise HTTPException(status_code=404, detail=f"Order '{order_id}' not found")
        return await _build_order_response(conn, row)
