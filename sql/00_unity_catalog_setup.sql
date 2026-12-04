-- ==============================================================================
-- RetailQ: Unity Catalog Schemas & Volume Setup (Databricks SQL)
-- ==============================================================================
-- Note for Databricks Free Edition:
--   Free Edition uses the built-in `workspace` catalog (external storage
--   locations are not supported). Replace `workspace` below if running in a
--   paid workspace with a dedicated catalog (e.g., `retailq`).
-- ==============================================================================

USE CATALOG workspace;

CREATE SCHEMA IF NOT EXISTS workspace.retailq_bronze
  COMMENT 'Raw ingested datasets from Neon Postgres, Salesforce CRM, and transaction files';

CREATE SCHEMA IF NOT EXISTS workspace.retailq_silver
  COMMENT 'Cleansed, deduplicated, SCD Type 1/2 conformed tables and DQ quarantine tables';

CREATE SCHEMA IF NOT EXISTS workspace.retailq_gold
  COMMENT 'Curated dimensional Star Schema (fact_sales + dim_product, dim_account, dim_date)';

CREATE SCHEMA IF NOT EXISTS workspace.retailq_semantic
  COMMENT 'Governed Databricks Metric Views for BI dashboards and Genie Space';

-- Managed Volume for Auto Loader incremental file ingestion (transactions)
CREATE VOLUME IF NOT EXISTS workspace.retailq_bronze.transactions_raw
  COMMENT 'Landing volume for raw retail transaction JSON/CSV files ingested via Auto Loader';
