-- ==============================================================================
-- RetailQ: Neon Postgres Source DDL (Database: neondb)
-- ==============================================================================
-- Creates `product_catalog` and `inventory` tables.
-- Note: Downstream Silver pipelines enforce strict Data Quality (DQ) checks.
-- To allow intentional DQ test rows (null names, invalid categories, negative
-- prices/stock, null foreign keys) to land in the upstream source without
-- crashing seed scripts, non-PK columns intentionally omit CHECK/NOT NULL
-- constraints here (see PRD Risk Mitigation for dirty test rows).
-- ==============================================================================

CREATE TABLE IF NOT EXISTS product_catalog (
    product_id      VARCHAR(32) PRIMARY KEY,
    product_name    VARCHAR(255),
    category        VARCHAR(100),
    subcategory     VARCHAR(100),
    brand           VARCHAR(100),
    unit_price      NUMERIC(10, 2),
    supplier_name   VARCHAR(150),
    launch_date     DATE,
    is_active       BOOLEAN DEFAULT TRUE,
    updated_at      TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS inventory (
    inventory_id        VARCHAR(32) PRIMARY KEY,
    product_id          VARCHAR(32),
    store_id            VARCHAR(32),
    stock_quantity      INTEGER,
    reorder_level       INTEGER,
    warehouse_location  VARCHAR(100),
    last_stock_update   TIMESTAMP WITH TIME ZONE DEFAULT NOW()
);

-- Helpful indexes for incremental watermark extraction (fallback loader)
CREATE INDEX IF NOT EXISTS idx_product_catalog_updated_at
    ON product_catalog (updated_at);

CREATE INDEX IF NOT EXISTS idx_inventory_last_stock_update
    ON inventory (last_stock_update);
