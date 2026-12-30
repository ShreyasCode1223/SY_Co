# SY Company — System Architecture & Design

## 1. Overview
**SY Company** is a local, production-style automated e-commerce platform built for educational purposes. It demonstrates clean separation between **synchronous checkout** (strong consistency, ACID transactions, row-level locking) and **asynchronous fulfillment** (transactional outbox pattern, Redis Streams, retries, dead-letter queue).

The platform serves two distinct surfaces:
1. **Customer Storefront (`user-store`)** — Browse products, manage cart, perform idempotent checkout with synchronous payment feedback, and track live order status.
2. **Warehouse Portal (`warehouse-portal`)** — Monitor incoming paid orders, inspect live inventory and low-stock alerts, advance orders through `PACKED -> SHIPPED -> DELIVERED`, restock SKUs (invalidating Redis cache), and observe outbox/fulfillment pipeline health.

## 2. High-Level Architecture

```mermaid
flowchart LR
    subgraph Frontends
        US["Customer Storefront<br/>(user-store :3000)"]
        WP["Warehouse Portal<br/>(warehouse-portal :3001)"]
    end

    subgraph APIs["FastAPI Services"]
        CS["Catalog Service (:8001)"]
        OS["Order Service (:8002)"]
        WS["Warehouse Service (:8003)"]
    end

    subgraph Data["Data & Broker"]
        PG[("PostgreSQL 16")]
        RD[("Redis 7<br/>Cache + Streams")]
    end

    subgraph Workers["Async Workers"]
        OP["Outbox Publisher"]
        FW["Fulfillment Worker"]
        NW["Notification Worker"]
    end

    US --> CS
    US --> OS
    WP --> WS
    WP --> CS

    CS --> RD
    CS --> PG
    OS --> PG
    WS --> PG
    WS --> RD

    OP -->|"polls outbox_events"| PG
    OP -->|"XADD events:orders"| RD
    RD -->|"XREADGROUP fulfillment-group"| FW
    RD -->|"XREADGROUP notification-group"| NW
    FW --> PG
    FW -->|"retries >= 3 -> XADD dlq:orders"| RD
    NW -->|"retries >= 3 -> XADD dlq:orders"| RD
```

## 3. Core Design Patterns

### 3.1 Preventing Overselling (`SELECT ... FOR UPDATE`)
When `POST /orders` executes, the `order_service` sorts the requested SKUs lexicographically (to prevent deadlocks when two concurrent orders buy overlapping SKUs in different order) and runs:

```sql
SELECT id, sku, name, price_cents, stock_quantity
FROM products
WHERE sku = ANY($1)
ORDER BY sku
FOR UPDATE;
```

PostgreSQL acquires row-level exclusive locks for the duration of the transaction. Concurrent transactions attempting to buy the same SKU block until the first commits or rolls back, guaranteeing stock never goes negative.

### 3.2 Idempotent Checkout (`Idempotency-Key`)
`POST /orders` requires an `Idempotency-Key` header (UUID recommended). The key is checked against `idempotency_keys`:
- If the key already exists with a saved response, the exact cached HTTP status and JSON body are returned immediately without re-charging or double-decrementing stock.
- If a concurrent duplicate arrives while the key is still `IN_PROGRESS`, the service returns `409 Conflict`.
- On completion (`201 Created` or `402 Payment Required`), the response payload and status code are stored in the same transaction.

### 3.3 Synchronous Checkout State Machine
Inside `POST /orders`:
1. Validate `Idempotency-Key`.
2. Begin transaction -> lock inventory rows (`FOR UPDATE`) -> verify stock -> decrement stock.
3. Insert `orders` row (`PENDING_PAYMENT`) and `order_items` rows.
4. Execute mock payment gateway check (configurable `PAYMENT_SUCCESS_RATE` and `PAYMENT_DELAY_MS`).
5. **Payment Succeeds**: Update order to `PAID`, insert `payments` row (`SUCCEEDED`), insert `order.paid` event into `outbox_events`, store idempotency response, commit -> return `201 Created`.
6. **Payment Fails**: Restore decremented stock, update order to `CANCELLED`, insert `payments` row (`FAILED`), store idempotency response, commit -> return `402 Payment Required`.

### 3.4 Transactional Outbox Pattern
The `order.paid` event is written to PostgreSQL's `outbox_events` table in the **exact same ACID transaction** as the order status change. This eliminates the dual-write problem where an order is marked `PAID` but the broker event is lost (or vice versa).

The `outbox_publisher` worker polls `WHERE published_at IS NULL ORDER BY created_at LIMIT 50 FOR UPDATE SKIP LOCKED`, publishes each event to Redis Stream `events:orders` via `XADD`, and updates `published_at = NOW()`.

### 3.5 Redis Streams, Consumer Groups & DLQ
- Stream: `events:orders`
- Dead-Letter Queue: `dlq:orders`
- Consumer Groups:
  - `fulfillment-group` (`fulfillment_worker`) — generates a JSON invoice in `invoices`, prepares the order for warehouse picking/packing (`warehouse_status = 'QUEUED'`).
  - `notification-group` (`notification_worker`) — logs structured mock email/SMS notifications and stores them in `notifications_log`.
- Retry policy: Each message carries/tracks a retry count in Redis (`retry:{group}:{msg_id}`). Transient failures are retried up to `MAX_STREAM_RETRIES` (default `3`). After 3 failures, the payload and error metadata are pushed to `dlq:orders` and acknowledged (`XACK`) so the consumer group is not blocked.

### 3.6 Warehouse Status Transitions
Allowed state transitions enforced by `warehouse_service`:
- `PAID` -> `PACKED`
- `PACKED` -> `SHIPPED`
- `SHIPPED` -> `DELIVERED`

Each transition updates `orders.status`, writes an audit row to `order_events_log` (or `outbox_events` so the notification worker notifies the customer of `order.packed`, `order.shipped`, `order.delivered`), and returns the updated order.

### 3.7 Redis Catalog Caching & Invalidation
- `GET /products` caches under `catalog:products:all` (or filtered key `catalog:products:cat:{category}`) with a short TTL (`60s`).
- `GET /products/{sku}` caches under `catalog:product:{sku}` with TTL (`60s`).
- When `POST /warehouse/inventory/restock` updates stock, or when an order commits stock changes, the relevant keys (`catalog:product:{sku}` and `catalog:products:*`) are invalidated via Redis `DEL`/`SCAN`.

## 4. Service Port Map (Local / Docker Compose)
| Service | Port | Description |
|---|---|---|
| `user-store` (nginx) | `3000` | Customer Storefront static UI |
| `warehouse-portal` (nginx) | `3001` | Warehouse Operations Portal static UI |
| `catalog_service` | `8001` | Product catalog API (Redis cached) |
| `order_service` | `8002` | Checkout & order tracking API |
| `warehouse_service` | `8003` | Warehouse fulfillment, inventory & pipeline API |
| `postgres` | `5432` | PostgreSQL 16 database |
| `redis` | `6379` | Redis 7 cache & streams broker |
