-- ==============================================================================
-- RetailQ: Databricks SQL Medallion Pipeline (Free Edition Compatible)
-- ==============================================================================
-- Executes Bronze -> Silver (DQ + Quarantine + SCD Type 1 / Type 2) -> Gold
-- Star Schema directly on a Databricks Serverless SQL Warehouse.
-- ==============================================================================

USE CATALOG workspace;

-- ==============================================================================
-- 1. SILVER: PRODUCT CATALOG (DQ Split + SCD Type 2 History + Current View)
-- ==============================================================================
CREATE OR REPLACE TABLE workspace.retailq_silver.product_catalog_quarantine AS
SELECT
    *,
    'QUARANTINED' AS dq_status,
    CONCAT_WS(
        ';',
        CASE WHEN product_id IS NULL OR TRIM(product_id) = '' THEN 'NULL_PRODUCT_ID' END,
        CASE WHEN product_name IS NULL OR TRIM(product_name) = '' THEN 'NULL_PRODUCT_NAME' END,
        CASE WHEN unit_price IS NULL OR unit_price <= 0 THEN 'NON_POSITIVE_UNIT_PRICE' END,
        CASE WHEN category NOT IN ('Electronics', 'Apparel', 'Home & Kitchen', 'Footwear', 'Beauty', 'Sports') THEN 'INVALID_CATEGORY' END
    ) AS dq_failure_reason
FROM workspace.retailq_bronze.product_catalog
WHERE product_id IS NULL
   OR TRIM(product_id) = ''
   OR product_name IS NULL
   OR TRIM(product_name) = ''
   OR unit_price IS NULL
   OR unit_price <= 0
   OR category NOT IN ('Electronics', 'Apparel', 'Home & Kitchen', 'Footwear', 'Beauty', 'Sports');

CREATE TABLE IF NOT EXISTS workspace.retailq_silver.product_catalog_history (
    product_id      STRING,
    product_name    STRING,
    category        STRING,
    subcategory     STRING,
    brand           STRING,
    unit_price      DOUBLE,
    supplier_name   STRING,
    launch_date     DATE,
    is_active       BOOLEAN,
    updated_at      TIMESTAMP,
    effective_from  TIMESTAMP,
    effective_to    TIMESTAMP,
    is_current      BOOLEAN
) USING DELTA;

-- Expire changed active records (SCD Type 2)
MERGE INTO workspace.retailq_silver.product_catalog_history AS tgt
USING (
    SELECT
        product_id,
        TRIM(product_name) AS product_name,
        TRIM(category) AS category,
        subcategory,
        brand,
        CAST(unit_price AS DOUBLE) AS unit_price,
        supplier_name,
        CAST(launch_date AS DATE) AS launch_date,
        is_active,
        CAST(updated_at AS TIMESTAMP) AS updated_at
    FROM workspace.retailq_bronze.product_catalog
    WHERE product_id IS NOT NULL
      AND TRIM(product_id) <> ''
      AND product_name IS NOT NULL
      AND TRIM(product_name) <> ''
      AND unit_price > 0
      AND category IN ('Electronics', 'Apparel', 'Home & Kitchen', 'Footwear', 'Beauty', 'Sports')
) AS src
ON tgt.product_id = src.product_id AND tgt.is_current = TRUE
WHEN MATCHED AND (
    tgt.product_name <> src.product_name
    OR tgt.category <> src.category
    OR tgt.unit_price <> src.unit_price
    OR tgt.is_active <> src.is_active
) THEN UPDATE SET
    tgt.effective_to = src.updated_at,
    tgt.is_current = FALSE;

-- Insert new or updated current SCD Type 2 rows
INSERT INTO workspace.retailq_silver.product_catalog_history
SELECT
    src.product_id,
    src.product_name,
    src.category,
    src.subcategory,
    src.brand,
    src.unit_price,
    src.supplier_name,
    src.launch_date,
    src.is_active,
    src.updated_at,
    src.updated_at AS effective_from,
    CAST(NULL AS TIMESTAMP) AS effective_to,
    TRUE AS is_current
FROM (
    SELECT
        product_id,
        TRIM(product_name) AS product_name,
        TRIM(category) AS category,
        subcategory,
        brand,
        CAST(unit_price AS DOUBLE) AS unit_price,
        supplier_name,
        CAST(launch_date AS DATE) AS launch_date,
        is_active,
        CAST(updated_at AS TIMESTAMP) AS updated_at
    FROM workspace.retailq_bronze.product_catalog
    WHERE product_id IS NOT NULL
      AND TRIM(product_id) <> ''
      AND product_name IS NOT NULL
      AND TRIM(product_name) <> ''
      AND unit_price > 0
      AND category IN ('Electronics', 'Apparel', 'Home & Kitchen', 'Footwear', 'Beauty', 'Sports')
) AS src
LEFT JOIN workspace.retailq_silver.product_catalog_history AS cur
  ON src.product_id = cur.product_id AND cur.is_current = TRUE
WHERE cur.product_id IS NULL;

CREATE OR REPLACE VIEW workspace.retailq_silver.product_catalog AS
SELECT
    product_id,
    product_name,
    category,
    subcategory,
    brand,
    unit_price,
    supplier_name,
    launch_date,
    is_active,
    updated_at
FROM workspace.retailq_silver.product_catalog_history
WHERE is_current = TRUE;

-- ==============================================================================
-- 2. SILVER: INVENTORY (DQ Quarantine + SCD Type 1)
-- ==============================================================================
CREATE OR REPLACE TABLE workspace.retailq_silver.inventory_quarantine AS
SELECT
    *,
    'QUARANTINED' AS dq_status,
    CONCAT_WS(
        ';',
        CASE WHEN inventory_id IS NULL OR TRIM(inventory_id) = '' THEN 'NULL_INVENTORY_ID' END,
        CASE WHEN product_id IS NULL OR TRIM(product_id) = '' THEN 'NULL_PRODUCT_ID' END,
        CASE WHEN store_id IS NULL OR TRIM(store_id) = '' THEN 'NULL_STORE_ID' END,
        CASE WHEN stock_quantity IS NULL OR stock_quantity < 0 THEN 'NEGATIVE_STOCK_QUANTITY' END,
        CASE WHEN reorder_level IS NULL OR reorder_level < 0 THEN 'NEGATIVE_REORDER_LEVEL' END
    ) AS dq_failure_reason
FROM workspace.retailq_bronze.inventory
WHERE inventory_id IS NULL
   OR TRIM(inventory_id) = ''
   OR product_id IS NULL
   OR TRIM(product_id) = ''
   OR store_id IS NULL
   OR TRIM(store_id) = ''
   OR stock_quantity IS NULL
   OR stock_quantity < 0
   OR reorder_level IS NULL
   OR reorder_level < 0;

CREATE TABLE IF NOT EXISTS workspace.retailq_silver.inventory (
    inventory_id        STRING,
    product_id          STRING,
    store_id            STRING,
    stock_quantity      INT,
    reorder_level       INT,
    is_low_stock        BOOLEAN,
    warehouse_location  STRING,
    last_stock_update   TIMESTAMP
) USING DELTA;

MERGE INTO workspace.retailq_silver.inventory AS tgt
USING (
    SELECT
        inventory_id,
        product_id,
        store_id,
        CAST(stock_quantity AS INT) AS stock_quantity,
        CAST(reorder_level AS INT) AS reorder_level,
        (CAST(stock_quantity AS INT) <= CAST(reorder_level AS INT)) AS is_low_stock,
        warehouse_location,
        CAST(last_stock_update AS TIMESTAMP) AS last_stock_update
    FROM workspace.retailq_bronze.inventory
    WHERE inventory_id IS NOT NULL AND TRIM(inventory_id) <> ''
      AND product_id IS NOT NULL AND TRIM(product_id) <> ''
      AND store_id IS NOT NULL AND TRIM(store_id) <> ''
      AND stock_quantity >= 0
      AND reorder_level >= 0
) AS src
ON tgt.inventory_id = src.inventory_id
WHEN MATCHED AND src.last_stock_update >= tgt.last_stock_update THEN UPDATE SET
    tgt.product_id = src.product_id,
    tgt.store_id = src.store_id,
    tgt.stock_quantity = src.stock_quantity,
    tgt.reorder_level = src.reorder_level,
    tgt.is_low_stock = src.is_low_stock,
    tgt.warehouse_location = src.warehouse_location,
    tgt.last_stock_update = src.last_stock_update
WHEN NOT MATCHED THEN INSERT *;

-- ==============================================================================
-- 3. SILVER: SALESFORCE CRM & DEDUPLICATED TRANSACTIONS
-- ==============================================================================
CREATE OR REPLACE TABLE workspace.retailq_silver.sf_account AS
SELECT
    Id AS account_id,
    Name AS account_name,
    Type AS account_type,
    Industry AS industry,
    BillingCity AS billing_city,
    BillingState AS billing_state,
    BillingCountry AS billing_country,
    COALESCE(CAST(AnnualRevenue AS DOUBLE), 0.0) AS annual_revenue,
    Segment AS segment,
    CAST(LastModifiedDate AS TIMESTAMP) AS last_modified_at
FROM (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY Id ORDER BY LastModifiedDate DESC) AS rn
    FROM workspace.retailq_bronze.sf_account
    WHERE Id IS NOT NULL
)
WHERE rn = 1;

CREATE OR REPLACE TABLE workspace.retailq_silver.sf_opportunity AS
SELECT
    Id AS opportunity_id,
    AccountId AS account_id,
    Name AS opportunity_name,
    StageName AS stage_name,
    COALESCE(CAST(Amount AS DOUBLE), 0.0) AS amount,
    CAST(CloseDate AS DATE) AS close_date,
    CAST(Probability AS DOUBLE) AS probability,
    CAST(LastModifiedDate AS TIMESTAMP) AS last_modified_at
FROM (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY Id ORDER BY LastModifiedDate DESC) AS rn
    FROM workspace.retailq_bronze.sf_opportunity
    WHERE Id IS NOT NULL
)
WHERE rn = 1;

CREATE OR REPLACE TABLE workspace.retailq_silver.transactions_quarantine AS
SELECT
    *,
    'QUARANTINED' AS dq_status,
    CONCAT_WS(
        ';',
        CASE WHEN transaction_id IS NULL OR TRIM(transaction_id) = '' THEN 'NULL_TRANSACTION_ID' END,
        CASE WHEN product_id IS NULL OR TRIM(product_id) = '' THEN 'NULL_PRODUCT_ID' END,
        CASE WHEN store_id IS NULL OR TRIM(store_id) = '' THEN 'NULL_STORE_ID' END,
        CASE WHEN quantity IS NULL OR quantity <= 0 THEN 'NON_POSITIVE_QUANTITY' END,
        CASE WHEN unit_price IS NULL OR unit_price <= 0 THEN 'NON_POSITIVE_UNIT_PRICE' END,
        CASE WHEN COALESCE(discount_amount, 0) < 0 THEN 'NEGATIVE_DISCOUNT' END
    ) AS dq_failure_reason
FROM workspace.retailq_bronze.transactions
WHERE transaction_id IS NULL
   OR TRIM(transaction_id) = ''
   OR product_id IS NULL
   OR TRIM(product_id) = ''
   OR store_id IS NULL
   OR TRIM(store_id) = ''
   OR quantity IS NULL
   OR quantity <= 0
   OR unit_price IS NULL
   OR unit_price <= 0
   OR COALESCE(discount_amount, 0) < 0;

CREATE OR REPLACE TABLE workspace.retailq_silver.transactions AS
WITH deduped AS (
    SELECT
        transaction_id,
        CAST(transaction_ts AS TIMESTAMP) AS transaction_ts,
        store_id,
        account_id,
        product_id,
        CAST(quantity AS INT) AS quantity,
        CAST(unit_price AS DOUBLE) AS unit_price,
        COALESCE(CAST(discount_amount AS DOUBLE), 0.0) AS discount_amount,
        payment_method,
        channel,
        ROW_NUMBER() OVER (PARTITION BY transaction_id ORDER BY _ingested_at DESC) AS rn
    FROM workspace.retailq_bronze.transactions
    WHERE transaction_id IS NOT NULL AND TRIM(transaction_id) <> ''
      AND product_id IS NOT NULL AND TRIM(product_id) <> ''
      AND store_id IS NOT NULL AND TRIM(store_id) <> ''
      AND quantity > 0
      AND unit_price > 0
      AND COALESCE(discount_amount, 0) >= 0
)
SELECT
    transaction_id,
    transaction_ts,
    store_id,
    account_id,
    product_id,
    quantity,
    unit_price,
    discount_amount,
    ROUND(quantity * unit_price, 2) AS gross_revenue,
    ROUND(GREATEST(quantity * unit_price - discount_amount, 0.0), 2) AS net_revenue,
    payment_method,
    channel
FROM deduped
WHERE rn = 1;

-- ==============================================================================
-- 4. GOLD LAYER: STAR SCHEMA (fact_sales + dim_product + dim_account + dim_date)
-- ==============================================================================
CREATE OR REPLACE TABLE workspace.retailq_gold.dim_product AS
WITH inv_agg AS (
    SELECT
        product_id,
        SUM(stock_quantity) AS total_stock_quantity,
        SUM(CASE WHEN is_low_stock THEN 1 ELSE 0 END) AS low_stock_locations
    FROM workspace.retailq_silver.inventory
    GROUP BY product_id
)
SELECT
    p.product_id,
    p.product_name,
    p.category,
    p.subcategory,
    p.brand,
    p.unit_price,
    p.supplier_name,
    p.launch_date,
    p.is_active,
    COALESCE(i.total_stock_quantity, 0) AS total_stock_quantity,
    (COALESCE(i.low_stock_locations, 0) > 0) AS has_low_stock_alert
FROM workspace.retailq_silver.product_catalog AS p
LEFT JOIN inv_agg AS i ON p.product_id = i.product_id;

CREATE OR REPLACE TABLE workspace.retailq_gold.dim_account AS
WITH opp_agg AS (
    SELECT
        account_id,
        COUNT(*) AS opportunity_count,
        ROUND(SUM(CASE WHEN stage_name = 'Closed Won' THEN amount ELSE 0.0 END), 2) AS closed_won_amount,
        ROUND(SUM(CASE WHEN stage_name <> 'Closed Won' THEN amount ELSE 0.0 END), 2) AS open_pipeline_amount
    FROM workspace.retailq_silver.sf_opportunity
    GROUP BY account_id
)
SELECT
    a.account_id,
    a.account_name,
    a.account_type,
    a.industry,
    a.billing_city,
    a.billing_state,
    a.billing_country,
    a.segment,
    a.annual_revenue,
    COALESCE(o.opportunity_count, 0) AS opportunity_count,
    COALESCE(o.closed_won_amount, 0.0) AS closed_won_amount,
    COALESCE(o.open_pipeline_amount, 0.0) AS open_pipeline_amount
FROM workspace.retailq_silver.sf_account AS a
LEFT JOIN opp_agg AS o ON a.account_id = o.account_id;

CREATE OR REPLACE TABLE workspace.retailq_gold.dim_date AS
SELECT DISTINCT
    CAST(DATE_FORMAT(transaction_ts, 'yyyyMMdd') AS INT) AS date_key,
    TO_DATE(transaction_ts) AS full_date,
    YEAR(transaction_ts) AS year,
    QUARTER(transaction_ts) AS quarter,
    MONTH(transaction_ts) AS month,
    DATE_FORMAT(transaction_ts, 'MMMM') AS month_name,
    DATE_FORMAT(transaction_ts, 'EEEE') AS day_of_week,
    DAYOFWEEK(transaction_ts) IN (1, 7) AS is_weekend
FROM workspace.retailq_silver.transactions;

CREATE OR REPLACE TABLE workspace.retailq_gold.fact_sales AS
SELECT
    t.transaction_id,
    CAST(DATE_FORMAT(t.transaction_ts, 'yyyyMMdd') AS INT) AS date_key,
    t.transaction_ts,
    t.product_id,
    t.account_id,
    t.store_id,
    t.channel,
    t.payment_method,
    t.quantity,
    t.unit_price,
    t.discount_amount,
    t.gross_revenue,
    t.net_revenue
FROM workspace.retailq_silver.transactions AS t
INNER JOIN workspace.retailq_gold.dim_product AS p ON t.product_id = p.product_id
INNER JOIN workspace.retailq_gold.dim_account AS a ON t.account_id = a.account_id;
