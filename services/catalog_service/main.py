"""SY Company Catalog Service — FastAPI with Redis caching."""

import json
from contextlib import asynccontextmanager
from typing import Optional

from fastapi import FastAPI, HTTPException, Query, Request, Response
from fastapi.middleware.cors import CORSMiddleware

from shared.config import get_settings
from shared.db import create_db_pool
from shared.logging_utils import configure_logging, new_trace_id, set_trace_id
from shared.redis_client import create_redis_client
from shared.schemas import ProductListResponse, ProductOut

settings = get_settings()
logger = configure_logging("catalog-service", settings.log_level)


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.db = await create_db_pool(settings.database_url)
    app.state.redis = create_redis_client(settings.redis_url)
    logger.info("Catalog Service started")
    try:
        yield
    finally:
        await app.state.redis.aclose()
        await app.state.db.close()
        logger.info("Catalog Service stopped")


app = FastAPI(title="SY Company — Catalog Service", version="1.0.0", lifespan=lifespan)

app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.cors_origin_list,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
    expose_headers=["X-Cache", "X-Trace-ID"],
)


@app.middleware("http")
async def trace_middleware(request: Request, call_next):
    trace_id = request.headers.get("X-Trace-ID") or new_trace_id()
    set_trace_id(trace_id)
    response = await call_next(request)
    response.headers["X-Trace-ID"] = trace_id
    return response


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
            {"service": "catalog-service", "status": "ok" if status_code == 200 else "degraded", "db": db_ok, "redis": redis_ok}
        ),
        media_type="application/json",
        status_code=status_code,
    )


@app.get("/products", response_model=ProductListResponse)
async def list_products(
    response: Response,
    category: Optional[str] = Query(default=None, max_length=100),
    search: Optional[str] = Query(default=None, max_length=100),
):
    cat_key = (category or "all").strip().lower()
    search_key = (search or "").strip().lower()
    cache_key = f"catalog:products:cat:{cat_key}:q:{search_key or 'none'}"

    cached = await app.state.redis.get(cache_key)
    if cached:
        data = json.loads(cached)
        response.headers["X-Cache"] = "HIT"
        logger.info("Catalog cache hit", extra={"extra_data": {"cache_key": cache_key}})
        return ProductListResponse(items=data["items"], total=data["total"], cache_hit=True)

    clauses = ["is_active = TRUE"]
    params: list[object] = []
    if category and category.lower() != "all":
        params.append(category)
        clauses.append(f"LOWER(category) = LOWER(${len(params)})")
    if search:
        params.append(f"%{search}%")
        clauses.append(f"(LOWER(name) LIKE LOWER(${len(params)}) OR LOWER(sku) LIKE LOWER(${len(params)}) OR LOWER(description) LIKE LOWER(${len(params)}))")

    sql = f"""
        SELECT id, sku, name, description, category, price_cents,
               stock_quantity, low_stock_threshold, image_url, is_active,
               created_at, updated_at
        FROM products
        WHERE {' AND '.join(clauses)}
        ORDER BY category ASC, name ASC
    """
    async with app.state.db.acquire() as conn:
        rows = await conn.fetch(sql, *params)

    items = [ProductOut(**dict(row)).model_dump(mode="json") for row in rows]
    payload = {"items": items, "total": len(items)}
    await app.state.redis.setex(cache_key, settings.catalog_cache_ttl_seconds, json.dumps(payload))

    response.headers["X-Cache"] = "MISS"
    logger.info("Catalog cache miss; populated Redis", extra={"extra_data": {"cache_key": cache_key, "count": len(items)}})
    return ProductListResponse(items=items, total=len(items), cache_hit=False)


@app.get("/products/{sku}", response_model=ProductOut)
async def get_product(sku: str, response: Response):
    normalized_sku = sku.strip().upper()
    cache_key = f"catalog:product:{normalized_sku}"

    cached = await app.state.redis.get(cache_key)
    if cached:
        response.headers["X-Cache"] = "HIT"
        return ProductOut(**json.loads(cached))

    async with app.state.db.acquire() as conn:
        row = await conn.fetchrow(
            """
            SELECT id, sku, name, description, category, price_cents,
                   stock_quantity, low_stock_threshold, image_url, is_active,
                   created_at, updated_at
            FROM products
            WHERE UPPER(sku) = $1 AND is_active = TRUE
            """,
            normalized_sku,
        )

    if not row:
        raise HTTPException(status_code=404, detail=f"Product with SKU '{sku}' not found")

    product = ProductOut(**dict(row))
    await app.state.redis.setex(
        cache_key,
        settings.catalog_cache_ttl_seconds,
        json.dumps(product.model_dump(mode="json")),
    )
    response.headers["X-Cache"] = "MISS"
    return product
