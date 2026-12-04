# RetailQ Ingestion Layer (LakeFlow Connect & Free Edition Fallback)

## 1. Databricks LakeFlow Connect (Standard / Paid Workspaces)

In a full Databricks workspace with external cloud storage and classic/serverless LakeFlow Connect support:

1. **Neon Postgres Ingestion (CDC / Incremental)**
   - Create a Unity Catalog Connection (`postgresql`) pointing to your Neon Postgres host (`ep-xxx.aws.neon.tech`, port `5432`, SSL `require`).
   - Create a **LakeFlow Connect Managed Ingestion Pipeline** selecting `public.product_catalog` and `public.inventory` from `neondb`, targeting `<catalog>.retailq_bronze`.
2. **Salesforce Ingestion**
   - Create a Unity Catalog Connection (`salesforce`) via OAuth 2.0.
   - Configure a LakeFlow Connect Salesforce ingestion pipeline for `Account` and `Opportunity` objects into `<catalog>.retailq_bronze`.
3. **Transaction Files (Auto Loader)**
   - Upload `data/sample/transactions_*.json` to `/Volumes/<catalog>/retailq_bronze/transactions_raw`.
   - Run `ingestion/autoloader_transactions.py` (or the SDP pipeline in `transformations/sdp_medallion_pipeline.py`).

---

## 2. Databricks Free Edition Caveat & Python/SQL Fallback

> **Platform Caveat:** Databricks Free Edition only provisions the built-in `workspace` catalog and does **not** allow creating external storage locations or non-Default storage catalogs—and LakeFlow Connect CDC connectors require dedicated external storage catalogs and classic compute.

To run the entire RetailQ project end-to-end on **Databricks Free Edition**:

1. **Seed Neon Postgres:**
   ```bash
   python -m ingestion.neon_seed_runner
   ```
2. **Verify Extraction Locally (Dry Run):**
   ```bash
   python -m ingestion.fallback_ingest_to_databricks --dry-run
   ```
3. **Load Bronze Tables & Stage Volume Files into Databricks Free Edition:**
   ```bash
   python -m ingestion.fallback_ingest_to_databricks --upload-volume
   ```
   - Extracts `product_catalog` & `inventory` incrementally from Neon Postgres using `updated_at` / `last_stock_update` watermarks.
   - Extracts Salesforce `Account` & `Opportunity` (from live Salesforce if `SF_*` env vars are set, otherwise from `data/sample/salesforce_*.csv`).
   - Uploads `data/sample/transactions_*.json` to `/Volumes/workspace/retailq_bronze/transactions_raw` and/or writes them into `workspace.retailq_bronze.transactions`.
