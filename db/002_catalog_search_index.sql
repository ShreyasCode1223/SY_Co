-- SY Company Migration 002: PostgreSQL Full-Text Search index for products
-- Repeatable / idempotent migration safe to apply on existing databases.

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

-- Helpful index for sorting by price and filtering active/in-stock items
CREATE INDEX IF NOT EXISTS idx_products_active_price
    ON products (price_cents ASC)
    WHERE is_active = TRUE;

CREATE INDEX IF NOT EXISTS idx_products_active_created
    ON products (created_at DESC)
    WHERE is_active = TRUE;
