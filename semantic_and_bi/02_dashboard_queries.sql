-- ==============================================================================
-- RetailQ: AI/BI Dashboard Queries (Lakeview / Databricks SQL)
-- ==============================================================================

USE CATALOG workspace;

-- Tile 1: Executive KPI Summary (Metric View)
SELECT
    MEASURE(total_net_revenue) AS total_net_revenue,
    MEASURE(total_gross_revenue) AS total_gross_revenue,
    MEASURE(transaction_count) AS total_transactions,
    MEASURE(units_sold) AS total_units_sold,
    ROUND(MEASURE(avg_order_value), 2) AS avg_order_value
FROM workspace.retailq_semantic.retail_sales_metrics;

-- Tile 2: Monthly Net Revenue Trend
SELECT
    sale_month,
    MEASURE(total_net_revenue) AS net_revenue,
    MEASURE(transaction_count) AS transactions
FROM workspace.retailq_semantic.retail_sales_metrics
GROUP BY sale_month
ORDER BY sale_month ASC;

-- Tile 3: Revenue & Units Sold by Product Category
SELECT
    category,
    MEASURE(total_net_revenue) AS net_revenue,
    MEASURE(units_sold) AS units_sold,
    MEASURE(total_discount) AS discounts
FROM workspace.retailq_semantic.retail_sales_metrics
GROUP BY category
ORDER BY net_revenue DESC;

-- Tile 4: Sales Mix by Channel & Account Segment
SELECT
    channel,
    account_segment,
    MEASURE(total_net_revenue) AS net_revenue,
    MEASURE(transaction_count) AS transactions
FROM workspace.retailq_semantic.retail_sales_metrics
GROUP BY channel, account_segment
ORDER BY net_revenue DESC;

-- Tile 5: Inventory Health by Warehouse & Status
SELECT
    warehouse_location,
    stock_status,
    MEASURE(total_stock_units) AS stock_units,
    MEASURE(low_stock_sku_count) AS low_stock_alerts,
    MEASURE(inventory_valuation_usd) AS inventory_value_usd
FROM workspace.retailq_semantic.inventory_health_metrics
GROUP BY warehouse_location, stock_status
ORDER BY warehouse_location, stock_status;

-- Tile 6: Actionable Low-Stock & Out-of-Stock Replenishment Table
SELECT
    product_id,
    product_name,
    category,
    store_id,
    warehouse_location,
    stock_quantity,
    reorder_level,
    (reorder_level - stock_quantity) AS units_below_reorder,
    stock_status
FROM workspace.retailq_gold.v_inventory_enriched
WHERE is_low_stock = TRUE
ORDER BY stock_quantity ASC, units_below_reorder DESC;

-- Tile 7: Top Accounts — Realized Sales vs Salesforce Pipeline
SELECT
    a.account_name,
    a.segment,
    a.closed_won_amount,
    a.open_pipeline_amount,
    COALESCE(ROUND(SUM(f.net_revenue), 2), 0.0) AS realized_retail_net_revenue
FROM workspace.retailq_gold.dim_account AS a
LEFT JOIN workspace.retailq_gold.fact_sales AS f ON a.account_id = f.account_id
GROUP BY a.account_name, a.segment, a.closed_won_amount, a.open_pipeline_amount
ORDER BY realized_retail_net_revenue DESC;
