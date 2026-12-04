-- ==============================================================================
-- RetailQ: Post-Pipeline Data Quality & Integrity Audit Queries (Databricks SQL)
-- ==============================================================================
-- Run after Bronze -> Silver -> Gold execution (or as a Databricks Job task)
-- to verify zero bad records leaked into Gold and quarantine counts are tracked.
-- ==============================================================================

USE CATALOG workspace;

-- 1. Layer Row Count Reconciliation
SELECT 'bronze.product_catalog' AS table_name, COUNT(*) AS row_count FROM workspace.retailq_bronze.product_catalog
UNION ALL
SELECT 'silver.product_catalog', COUNT(*) FROM workspace.retailq_silver.product_catalog
UNION ALL
SELECT 'silver.product_catalog_quarantine', COUNT(*) FROM workspace.retailq_silver.product_catalog_quarantine
UNION ALL
SELECT 'bronze.inventory', COUNT(*) FROM workspace.retailq_bronze.inventory
UNION ALL
SELECT 'silver.inventory', COUNT(*) FROM workspace.retailq_silver.inventory
UNION ALL
SELECT 'silver.inventory_quarantine', COUNT(*) FROM workspace.retailq_silver.inventory_quarantine
UNION ALL
SELECT 'bronze.transactions', COUNT(*) FROM workspace.retailq_bronze.transactions
UNION ALL
SELECT 'silver.transactions', COUNT(*) FROM workspace.retailq_silver.transactions
UNION ALL
SELECT 'silver.transactions_quarantine', COUNT(*) FROM workspace.retailq_silver.transactions_quarantine
UNION ALL
SELECT 'gold.fact_sales', COUNT(*) FROM workspace.retailq_gold.fact_sales
UNION ALL
SELECT 'gold.dim_product', COUNT(*) FROM workspace.retailq_gold.dim_product
UNION ALL
SELECT 'gold.dim_account', COUNT(*) FROM workspace.retailq_gold.dim_account
UNION ALL
SELECT 'gold.dim_date', COUNT(*) FROM workspace.retailq_gold.dim_date;

-- 2. Silver & Gold Invariant Assertions (Expected: 0 violations for every check)
SELECT
    'silver_product_invalid_price_or_name' AS check_name,
    COUNT(*) AS violation_count
FROM workspace.retailq_silver.product_catalog
WHERE product_id IS NULL OR product_name IS NULL OR unit_price <= 0

UNION ALL
SELECT
    'silver_inventory_invalid_stock_or_keys',
    COUNT(*)
FROM workspace.retailq_silver.inventory
WHERE inventory_id IS NULL OR product_id IS NULL OR store_id IS NULL OR stock_quantity < 0

UNION ALL
SELECT
    'gold_fact_sales_orphan_product',
    COUNT(*)
FROM workspace.retailq_gold.fact_sales f
LEFT JOIN workspace.retailq_gold.dim_product p ON f.product_id = p.product_id
WHERE p.product_id IS NULL

UNION ALL
SELECT
    'gold_fact_sales_orphan_date',
    COUNT(*)
FROM workspace.retailq_gold.fact_sales f
LEFT JOIN workspace.retailq_gold.dim_date d ON f.date_key = d.date_key
WHERE d.date_key IS NULL

UNION ALL
SELECT
    'gold_fact_sales_negative_revenue',
    COUNT(*)
FROM workspace.retailq_gold.fact_sales
WHERE quantity <= 0 OR net_revenue < 0;

-- 3. Quarantine Breakdown by Failure Reason
SELECT 'product_catalog' AS entity, dq_failure_reason, COUNT(*) AS quarantined_rows
FROM workspace.retailq_silver.product_catalog_quarantine
GROUP BY dq_failure_reason
UNION ALL
SELECT 'inventory', dq_failure_reason, COUNT(*)
FROM workspace.retailq_silver.inventory_quarantine
GROUP BY dq_failure_reason
UNION ALL
SELECT 'transactions', dq_failure_reason, COUNT(*)
FROM workspace.retailq_silver.transactions_quarantine
GROUP BY dq_failure_reason;
