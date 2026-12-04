-- ==============================================================================
-- RetailQ: Semantic Layer — Databricks Unity Catalog Metric Views
-- ==============================================================================
-- Creates denormalized analytical base views over the Gold Star Schema and
-- exposes governed Databricks Metric Views (`WITH METRICS LANGUAGE YAML`) for
-- AI/BI Dashboards and Genie Space.
-- ==============================================================================

USE CATALOG workspace;

-- ------------------------------------------------------------------------------
-- 1. Analytical Base Views (Star Schema Joins)
-- ------------------------------------------------------------------------------
CREATE OR REPLACE VIEW workspace.retailq_gold.v_sales_enriched AS
SELECT
    f.transaction_id,
    f.transaction_ts,
    d.full_date AS sale_date,
    d.year AS sale_year,
    d.quarter AS sale_quarter,
    d.month AS sale_month_num,
    d.month_name AS sale_month_name,
    d.is_weekend,
    f.store_id,
    f.channel,
    f.payment_method,
    f.product_id,
    p.product_name,
    p.category,
    p.subcategory,
    p.brand,
    f.account_id,
    a.account_name,
    a.segment AS account_segment,
    a.industry AS account_industry,
    a.billing_state,
    f.quantity,
    f.unit_price,
    f.discount_amount,
    f.gross_revenue,
    f.net_revenue
FROM workspace.retailq_gold.fact_sales AS f
INNER JOIN workspace.retailq_gold.dim_date AS d ON f.date_key = d.date_key
INNER JOIN workspace.retailq_gold.dim_product AS p ON f.product_id = p.product_id
INNER JOIN workspace.retailq_gold.dim_account AS a ON f.account_id = a.account_id;

CREATE OR REPLACE VIEW workspace.retailq_gold.v_inventory_enriched AS
SELECT
    i.inventory_id,
    i.product_id,
    p.product_name,
    p.category,
    p.brand,
    p.unit_price,
    i.store_id,
    i.warehouse_location,
    i.stock_quantity,
    i.reorder_level,
    i.is_low_stock,
    CASE
        WHEN i.stock_quantity = 0 THEN 'Out of Stock'
        WHEN i.stock_quantity <= i.reorder_level THEN 'Low Stock'
        ELSE 'Healthy'
    END AS stock_status,
    ROUND(i.stock_quantity * p.unit_price, 2) AS stock_value_usd,
    i.last_stock_update
FROM workspace.retailq_silver.inventory AS i
INNER JOIN workspace.retailq_gold.dim_product AS p ON i.product_id = p.product_id;

-- ------------------------------------------------------------------------------
-- 2. Metric View: Retail Sales & Revenue Metrics
-- ------------------------------------------------------------------------------
CREATE OR REPLACE VIEW workspace.retailq_semantic.retail_sales_metrics
WITH METRICS LANGUAGE YAML AS
$$
version: 1.1
comment: "Governed retail sales, order volume, and customer segment KPIs"
source: workspace.retailq_gold.v_sales_enriched

dimensions:
  - name: sale_date
    expr: sale_date
    display_name: "Sale Date"
  - name: sale_month
    expr: DATE_TRUNC('MONTH', sale_date)
    display_name: "Sale Month"
  - name: category
    expr: category
    display_name: "Product Category"
  - name: brand
    expr: brand
    display_name: "Brand"
  - name: product_name
    expr: product_name
    display_name: "Product Name"
  - name: channel
    expr: channel
    display_name: "Sales Channel"
  - name: account_segment
    expr: account_segment
    display_name: "Account Segment"
  - name: billing_state
    expr: billing_state
    display_name: "Account State"

measures:
  - name: total_net_revenue
    expr: SUM(net_revenue)
    display_name: "Total Net Revenue"
    format:
      type: currency
      currency_code: USD
  - name: total_gross_revenue
    expr: SUM(gross_revenue)
    display_name: "Total Gross Revenue"
    format:
      type: currency
      currency_code: USD
  - name: total_discount
    expr: SUM(discount_amount)
    display_name: "Total Discount Amount"
    format:
      type: currency
      currency_code: USD
  - name: transaction_count
    expr: COUNT(DISTINCT transaction_id)
    display_name: "Transaction Count"
  - name: units_sold
    expr: SUM(quantity)
    display_name: "Units Sold"
  - name: avg_order_value
    expr: SUM(net_revenue) / NULLIF(COUNT(DISTINCT transaction_id), 0)
    display_name: "Average Order Value"
    format:
      type: currency
      currency_code: USD
$$;

-- ------------------------------------------------------------------------------
-- 3. Metric View: Inventory Health & Stock Risk Metrics
-- ------------------------------------------------------------------------------
CREATE OR REPLACE VIEW workspace.retailq_semantic.inventory_health_metrics
WITH METRICS LANGUAGE YAML AS
$$
version: 1.1
comment: "Governed store and warehouse stock health, valuation, and low-stock risk KPIs"
source: workspace.retailq_gold.v_inventory_enriched

dimensions:
  - name: category
    expr: category
    display_name: "Product Category"
  - name: brand
    expr: brand
    display_name: "Brand"
  - name: warehouse_location
    expr: warehouse_location
    display_name: "Warehouse Region"
  - name: store_id
    expr: store_id
    display_name: "Store ID"
  - name: stock_status
    expr: stock_status
    display_name: "Stock Status"

measures:
  - name: total_stock_units
    expr: SUM(stock_quantity)
    display_name: "Total Stock Units"
  - name: low_stock_sku_count
    expr: SUM(CASE WHEN is_low_stock THEN 1 ELSE 0 END)
    display_name: "Low-Stock Alert Count"
  - name: out_of_stock_count
    expr: SUM(CASE WHEN stock_quantity = 0 THEN 1 ELSE 0 END)
    display_name: "Out-of-Stock Count"
  - name: inventory_valuation_usd
    expr: SUM(stock_value_usd)
    display_name: "Inventory Valuation (USD)"
    format:
      type: currency
      currency_code: USD
$$;

-- ------------------------------------------------------------------------------
-- 4. Example Metric View Queries (using MEASURE())
-- ------------------------------------------------------------------------------
-- SELECT
--     category,
--     MEASURE(total_net_revenue) AS net_revenue,
--     MEASURE(units_sold) AS units_sold,
--     MEASURE(transaction_count) AS transactions
-- FROM workspace.retailq_semantic.retail_sales_metrics
-- GROUP BY category
-- ORDER BY net_revenue DESC;
