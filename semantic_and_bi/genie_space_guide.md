# RetailQ Databricks Genie Space Configuration Guide

## 1. Curated Data Assets to Attach
When creating the **RetailQ Analytics Genie Space** in Databricks AI/BI:

Attach the following governed tables and Metric Views:
- `workspace.retailq_semantic.retail_sales_metrics` (Metric View — primary source for sales KPIs)
- `workspace.retailq_semantic.inventory_health_metrics` (Metric View — primary source for stock risk KPIs)
- `workspace.retailq_gold.fact_sales`
- `workspace.retailq_gold.dim_product`
- `workspace.retailq_gold.dim_account`
- `workspace.retailq_gold.dim_date`
- `workspace.retailq_gold.v_inventory_enriched`

## 2. General Instructions for Genie
Paste these instructions into **Genie Space → Settings → Instructions**:

```text
1. Always prefer `workspace.retailq_semantic.retail_sales_metrics` (using `MEASURE(...)`) for revenue, discount, units sold, order count, and average order value questions.
2. Always prefer `workspace.retailq_semantic.inventory_health_metrics` or `workspace.retailq_gold.v_inventory_enriched` for stock levels, low-stock alerts, out-of-stock SKUs, and inventory valuation.
3. "Net revenue" means `net_revenue` (after discounts); "Gross revenue" means `gross_revenue` (`quantity * unit_price`).
4. A product/store entry is considered "low stock" when `stock_quantity <= reorder_level` (`is_low_stock = TRUE`) and "out of stock" when `stock_quantity = 0`.
5. Join `fact_sales` to `dim_product` on `product_id`, `dim_account` on `account_id`, and `dim_date` on `date_key`.
6. Currency values are in USD.
```

## 3. Verification Prompts to Test in Genie Space
1. *"What is our total net revenue, gross revenue, and average order value?"*
2. *"Break down net revenue and units sold by product category."*
3. *"Which products are currently out of stock or below their reorder level, and in which warehouse?"*
4. *"Compare B2B vs Online vs In-Store net revenue."*
5. *"Which Enterprise accounts have the highest realized sales and open Salesforce pipeline?"*
6. *"Show monthly net revenue trends across October and November 2026."*
7. *"What is the total inventory valuation in USD by warehouse location?"*
8. *"Which brand generates the most net revenue?"*
