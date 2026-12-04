# RetailQ — Retail Medallion Lakehouse & AI Analytics Platform

End-to-end Retail Data Engineering & Lakehouse Analytics Platform adapted for **Databricks Free Edition** and a reproducible GitHub workflow, inspired by [databeli/databricks_course (`17_RetailQ_Project`)](https://github.com/databeli/databricks_course/tree/main/17_RetailQ_Project).

## Architecture Overview

```mermaid
flowchart LR
    PG["Neon Postgres (neondb)<br/>product_catalog, inventory"] -->|"LakeFlow Connect OR<br/>Python/SQL Fallback"| BR["Unity Catalog: Bronze<br/>workspace.retailq_bronze"]
    SF["Salesforce CRM<br/>Account, Opportunity"] -->|"LakeFlow Connect OR<br/>API / Sample CSV"| BR
    BLOB["Transaction JSON Files<br/>Volume / Blob Storage"] -->|"Auto Loader (cloudFiles)"| BR
    BR -->|"SDP Expectations / SQL DQ<br/>SCD Type 1 & Type 2"| SLV["Unity Catalog: Silver<br/>workspace.retailq_silver<br/>(+ Quarantine Tables)"]
    SLV -->|"Star Schema Modeling"| GLD["Unity Catalog: Gold<br/>fact_sales + dim_product,<br/>dim_account, dim_date"]
    GLD -->|"WITH METRICS LANGUAGE YAML"| SEM["Semantic Layer<br/>Metric Views"]
    SEM --> BI["AI/BI Dashboard &<br/>Genie Space"]
    JOB["Databricks Job<br/>(Schedule, Alerts, Git)"] -.->|"Orchestrates"| BR
    JOB -.->|"Orchestrates"| SLV
    JOB -.->|"Orchestrates"| GLD
    JOB -.->|"Orchestrates"| SEM
```

## Databricks Free Edition Caveat & Dual Ingestion Path

> **Important:** Databricks LakeFlow Connect CDC connectors require a non-Default external storage catalog and classic compute, which are restricted on **Databricks Free Edition** (where only the built-in `workspace` catalog is available).
>
> To ensure this repository runs **100% end-to-end on Free Edition**, we provide both:
> 1. **LakeFlow Connect + Auto Loader + Spark Declarative Pipelines (SDP)** definitions ([ingestion/README.md](ingestion/README.md), [ingestion/autoloader_transactions.py](ingestion/autoloader_transactions.py), [transformations/sdp_medallion_pipeline.py](transformations/sdp_medallion_pipeline.py))
> 2. **Free Edition Python/SQL Fallback Path** ([ingestion/fallback_ingest_to_databricks.py](ingestion/fallback_ingest_to_databricks.py) + [transformations/medallion_sql_fallback.sql](transformations/medallion_sql_fallback.sql)) targeting `workspace.retailq_*` schemas.

## Repository Structure

```text
.
├── data/sample/                    # Sample transaction JSON batches & Salesforce CSV fallbacks
├── ingestion/                      # LakeFlow notes, Auto Loader, Neon seed & Databricks fallback loader
├── orchestration/                  # Databricks Job JSON config & Git deployment guide
├── semantic_and_bi/                # Unity Catalog Metric Views, dashboard SQL/JSON & Genie Space guide
├── sql/                            # Unity Catalog setup, Neon DDL/seed (with DQ test rows), DQ audit SQL
├── tests/                          # Unit & integration tests for DQ rules, transforms & configs
├── transformations/                # Shared DQ rules, Lakeflow SDP pipeline & Free-Edition SQL pipeline
├── .env.example                    # Environment variable template (never commit .env)
├── .gitignore
├── requirements.txt
└── README.md
```

## Step-by-Step Setup (Milestones 1–5)

### Prerequisites & Local Setup

```bash
python -m venv .venv
source .venv/bin/activate   # Windows PowerShell: .venv\Scripts\Activate.ps1
pip install -r requirements.txt
cp .env.example .env        # Fill in Neon & Databricks credentials
```

### Milestone 1 — Source Setup & Seed Data (Neon Postgres)

1. Provision a free-tier Neon Postgres database (`neondb`) and set `NEON_DATABASE_URL` in `.env`.
2. Create `product_catalog` & `inventory` and insert valid rows + intentional DQ test rows (null names, negative prices/stock, invalid categories, null FKs):
   ```bash
   python -m ingestion.neon_seed_runner
   ```

### Milestone 2 — Ingestion & Free-Edition Fallback

1. Create Unity Catalog schemas (`retailq_bronze`, `retailq_silver`, `retailq_gold`, `retailq_semantic`) and the `transactions_raw` Volume by running [sql/00_unity_catalog_setup.sql](sql/00_unity_catalog_setup.sql) in Databricks SQL Editor.
2. Validate extraction locally first:
   ```bash
   python -m ingestion.fallback_ingest_to_databricks --dry-run
   ```
3. Ingest Neon Postgres, Salesforce (live API or `data/sample/salesforce_*.csv`), and transaction files into `workspace.retailq_bronze` (plus Volume upload):
   ```bash
   python -m ingestion.fallback_ingest_to_databricks --upload-volume
   ```

### Milestone 3 — Medallion Transformations & Gold Star Schema

- **Option A (Free Edition Serverless SQL):** Run [transformations/medallion_sql_fallback.sql](transformations/medallion_sql_fallback.sql).
- **Option B (Lakeflow Spark Declarative Pipelines):** Configure a pipeline using [transformations/sdp_medallion_pipeline.py](transformations/sdp_medallion_pipeline.py).

**Gold Star Schema (`workspace.retailq_gold`):**
- `fact_sales` (grain: transaction line item; keys `date_key`, `product_id`, `account_id`, `store_id`)
- `dim_product` (SCD Type 2 current product attributes + aggregated stock & `has_low_stock_alert`)
- `dim_account` (CRM account details + Salesforce `closed_won_amount` & `open_pipeline_amount`)
- `dim_date` (calendar attributes derived from `transaction_ts`)

### Milestone 4 — Metric Views, AI/BI Dashboard & Genie Space

1. Run [semantic_and_bi/01_metric_views.sql](semantic_and_bi/01_metric_views.sql) to create `retail_sales_metrics` and `inventory_health_metrics` (`WITH METRICS LANGUAGE YAML`).
2. Import [semantic_and_bi/dashboard_spec.lvdash.json](semantic_and_bi/dashboard_spec.lvdash.json) or build tiles using [semantic_and_bi/02_dashboard_queries.sql](semantic_and_bi/02_dashboard_queries.sql).
3. Configure your Genie Space following [semantic_and_bi/genie_space_guide.md](semantic_and_bi/genie_space_guide.md).

### Milestone 5 — Job Orchestration & Verification

1. Follow [orchestration/setup_and_deploy.md](orchestration/setup_and_deploy.md) to link GitHub to Databricks and import [orchestration/retailq_job.json](orchestration/retailq_job.json).
2. Run [sql/03_dq_checks.sql](sql/03_dq_checks.sql) to verify row counts, zero Gold orphan keys, and quarantine isolation.

## Running Local Tests & Linting

```bash
python -m unittest discover -s tests -v
ruff check .
```

## Interview Talking Points

- **Handling Platform Constraints Pragmatically:** Built dual ingestion/transformation paths so the architecture demonstrates native LakeFlow Connect & Spark Declarative Pipelines while running cleanly end-to-end within Databricks Free Edition storage/compute limits.
- **Zero-Crash Data Quality Isolation:** Bad upstream rows (null identifiers, negative prices/stock, invalid categories) are routed into `*_quarantine` tables with explicit `dq_failure_reason` tags rather than silently corrupting Gold KPIs or crashing pipelines.
- **Governed Semantic Layer:** Centralizing `total_net_revenue`, `avg_order_value`, and `low_stock_sku_count` in Unity Catalog Metric Views prevents metric drift between AI/BI Dashboards and natural-language Genie queries.
