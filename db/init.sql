-- SY Company PostgreSQL Schema & Seed Data

CREATE EXTENSION IF NOT EXISTS "pgcrypto";

-- ============================================================
-- 1. Products & Inventory
-- ============================================================
CREATE TABLE IF NOT EXISTS products (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    sku                 VARCHAR(64) UNIQUE NOT NULL,
    name                VARCHAR(200) NOT NULL,
    description         TEXT NOT NULL DEFAULT '',
    category            VARCHAR(100) NOT NULL DEFAULT 'General',
    price_cents         INTEGER NOT NULL CHECK (price_cents >= 0),
    stock_quantity      INTEGER NOT NULL CHECK (stock_quantity >= 0),
    low_stock_threshold INTEGER NOT NULL DEFAULT 10,
    image_url           TEXT NOT NULL DEFAULT '',
    is_active           BOOLEAN NOT NULL DEFAULT TRUE,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_products_category ON products(category);
CREATE INDEX IF NOT EXISTS idx_products_sku ON products(sku);

-- Full-text search generated column & GIN index (mirrors db/002_catalog_search_index.sql)
ALTER TABLE products
    ADD COLUMN IF NOT EXISTS search_vector tsvector
    GENERATED ALWAYS AS (
        setweight(to_tsvector('english', COALESCE(name, '')), 'A') ||
        setweight(to_tsvector('simple',  COALESCE(sku, '')), 'A') ||
        setweight(to_tsvector('english', COALESCE(category, '')), 'B') ||
        setweight(to_tsvector('english', COALESCE(description, '')), 'C')
    ) STORED;

CREATE INDEX IF NOT EXISTS idx_products_search_vector
    ON products USING GIN (search_vector);

CREATE INDEX IF NOT EXISTS idx_products_active_price
    ON products (price_cents ASC)
    WHERE is_active = TRUE;

CREATE INDEX IF NOT EXISTS idx_products_active_created
    ON products (created_at DESC)
    WHERE is_active = TRUE;

-- ============================================================
-- 2. Orders
-- ============================================================
CREATE TABLE IF NOT EXISTS orders (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    customer_name       VARCHAR(150) NOT NULL,
    customer_email      VARCHAR(200) NOT NULL,
    shipping_address    TEXT NOT NULL,
    status              VARCHAR(32) NOT NULL DEFAULT 'PENDING_PAYMENT'
                        CHECK (status IN ('PENDING_PAYMENT', 'PAID', 'PACKED', 'SHIPPED', 'DELIVERED', 'CANCELLED')),
    total_cents         INTEGER NOT NULL CHECK (total_cents >= 0),
    currency            VARCHAR(3) NOT NULL DEFAULT 'USD',
    warehouse_status    VARCHAR(32) NOT NULL DEFAULT 'NOT_QUEUED'
                        CHECK (warehouse_status IN ('NOT_QUEUED', 'QUEUED', 'PACKED', 'SHIPPED', 'DELIVERED')),
    tracking_number     VARCHAR(64),
    failure_reason      TEXT,
    trace_id            VARCHAR(64) NOT NULL,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_orders_status ON orders(status);
CREATE INDEX IF NOT EXISTS idx_orders_customer_email ON orders(customer_email);
CREATE INDEX IF NOT EXISTS idx_orders_created_at ON orders(created_at DESC);

-- ============================================================
-- 3. Order Items
-- ============================================================
CREATE TABLE IF NOT EXISTS order_items (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    order_id            UUID NOT NULL REFERENCES orders(id) ON DELETE CASCADE,
    product_id          UUID NOT NULL REFERENCES products(id),
    sku                 VARCHAR(64) NOT NULL,
    product_name        VARCHAR(200) NOT NULL,
    quantity            INTEGER NOT NULL CHECK (quantity > 0),
    unit_price_cents    INTEGER NOT NULL CHECK (unit_price_cents >= 0),
    line_total_cents    INTEGER NOT NULL CHECK (line_total_cents >= 0)
);

CREATE INDEX IF NOT EXISTS idx_order_items_order_id ON order_items(order_id);

-- ============================================================
-- 4. Payments
-- ============================================================
CREATE TABLE IF NOT EXISTS payments (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    order_id            UUID NOT NULL REFERENCES orders(id) ON DELETE CASCADE,
    provider            VARCHAR(50) NOT NULL DEFAULT 'mock-pay',
    provider_ref        VARCHAR(100),
    amount_cents        INTEGER NOT NULL CHECK (amount_cents >= 0),
    status              VARCHAR(32) NOT NULL CHECK (status IN ('SUCCEEDED', 'FAILED')),
    failure_reason      TEXT,
    processed_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_payments_order_id ON payments(order_id);

-- ============================================================
-- 5. Idempotency Keys
-- ============================================================
CREATE TABLE IF NOT EXISTS idempotency_keys (
    idempotency_key     VARCHAR(128) PRIMARY KEY,
    request_hash        VARCHAR(64) NOT NULL,
    status              VARCHAR(24) NOT NULL DEFAULT 'IN_PROGRESS'
                        CHECK (status IN ('IN_PROGRESS', 'COMPLETED')),
    response_status     INTEGER,
    response_body       JSONB,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- ============================================================
-- 6. Transactional Outbox Events
-- ============================================================
CREATE TABLE IF NOT EXISTS outbox_events (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    aggregate_type      VARCHAR(50) NOT NULL,
    aggregate_id        UUID NOT NULL,
    event_type          VARCHAR(64) NOT NULL,
    payload             JSONB NOT NULL,
    trace_id            VARCHAR(64) NOT NULL,
    attempts            INTEGER NOT NULL DEFAULT 0,
    last_error          TEXT,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    published_at        TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_outbox_unpublished
    ON outbox_events(created_at ASC)
    WHERE published_at IS NULL;

-- ============================================================
-- 7. Invoices (generated by fulfillment-worker)
-- ============================================================
CREATE TABLE IF NOT EXISTS invoices (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    order_id            UUID UNIQUE NOT NULL REFERENCES orders(id) ON DELETE CASCADE,
    invoice_number      VARCHAR(64) UNIQUE NOT NULL,
    invoice_json        JSONB NOT NULL,
    generated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- ============================================================
-- 8. Notifications Log (mock email/SMS by notification-worker)
-- ============================================================
CREATE TABLE IF NOT EXISTS notifications_log (
    id                  UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    order_id            UUID REFERENCES orders(id) ON DELETE SET NULL,
    channel             VARCHAR(16) NOT NULL CHECK (channel IN ('EMAIL', 'SMS')),
    recipient           VARCHAR(200) NOT NULL,
    event_type          VARCHAR(64) NOT NULL,
    message             TEXT NOT NULL,
    trace_id            VARCHAR(64),
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_notifications_order_id ON notifications_log(order_id);

-- ============================================================
-- 9. Seed Catalog Products
-- ============================================================
INSERT INTO products (sku, name, description, category, price_cents, stock_quantity, low_stock_threshold, image_url)
VALUES
    ('SY-ELC-001', 'SY AeroSound ANC Headphones', 'Wireless over-ear headphones with active noise cancellation, 40-hour battery life, and spatial audio.', 'Electronics', 14999, 25, 8, 'https://images.unsplash.com/photo-1505740420928-5e560c06d30e?w=600&q=80'),
    ('SY-ELC-002', 'SY MechPro 75% Keyboard', 'Hot-swappable wireless mechanical keyboard with tactile switches, aluminum frame, and PBT keycaps.', 'Electronics', 11999, 18, 6, 'https://images.unsplash.com/photo-1587829741301-dc798b83add3?w=600&q=80'),
    ('SY-ELC-003', 'SY UltraView 27" 4K Monitor', 'IPS 4K UHD display with USB-C 90W power delivery, HDR400, and ergonomic height-adjustable stand.', 'Electronics', 32999, 7, 10, 'https://images.unsplash.com/photo-1527443224154-c4a3942d3acf?w=600&q=80'),
    ('SY-ACC-001', 'SY Nomads Leather Laptop Sleeve', 'Minimalist full-grain leather sleeve for 14-inch and 16-inch laptops with magnetic clasp.', 'Accessories', 4999, 40, 10, 'https://images.unsplash.com/photo-1553062407-98eeb64c6a62?w=600&q=80'),
    ('SY-ACC-002', 'SY VoltMax 100W GaN Charger', 'Compact 4-port USB-C GaN wall charger capable of powering laptops, tablets, and phones simultaneously.', 'Accessories', 5999, 5, 10, 'https://images.unsplash.com/photo-1583863788434-e58a36330cf0?w=600&q=80'),
    ('SY-HOM-001', 'SY Lumina Smart Desk Lamp', 'Stepless dimming LED desk lamp with auto-brightness sensor and wireless phone charging base.', 'Home Office', 6999, 22, 8, 'https://images.unsplash.com/photo-1507473885765-e6ed057f782c?w=600&q=80'),
    ('SY-HOM-002', 'SY ErgoLift Laptop Stand', 'CNC-machined aluminum stand designed for optimal posture and improved airflow.', 'Home Office', 3999, 35, 10, 'https://images.unsplash.com/photo-1527864550417-7fd91fc51a46?w=600&q=80'),
    ('SY-HOM-003', 'SY BrewCore Pour-Over Kettle', 'Precision gooseneck electric kettle with PID temperature control and matte black finish.', 'Home Office', 8499, 4, 8, 'https://images.unsplash.com/photo-1517668808822-9ebb02f2a0e6?w=600&q=80')
ON CONFLICT (sku) DO NOTHING;
