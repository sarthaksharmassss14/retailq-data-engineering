# Orchestration & Git Integration Guide (Databricks Jobs)

## 1. Connect GitHub to Databricks Workspace
1. Push this repository to GitHub (confirm `.env` is **not** tracked).
2. In Databricks Workspace:
   - Go to **Workspace → Repos / Git folders → Add Git folder**.
   - Paste your GitHub repository URL and authenticate with a fine-grained GitHub Personal Access Token (PAT) if private.

## 2. Configure Secrets / Environment for Ingestion Task
On **Databricks Free Edition**:
- Serverless SQL tasks (`sql/00_unity_catalog_setup.sql`, `transformations/medallion_sql_fallback.sql`, `semantic_and_bi/01_metric_views.sql`, `sql/03_dq_checks.sql`) run directly against your Serverless SQL Warehouse via Git source.
- For the Neon Postgres extraction step (`ingestion/fallback_ingest_to_databricks.py`), either:
  - **Option A (Recommended on Free Edition):** Run `python -m ingestion.fallback_ingest_to_databricks --upload-volume` from your local terminal or GitHub Actions runner (using `.env` / GitHub Encrypted Secrets), then let the Databricks Job run the SQL/SDP tasks on schedule.
  - **Option B (Databricks Secrets):** Store `NEON_DATABASE_URL` in a Databricks Secret Scope (`databricks secrets put-secret retailq neon_database_url`) and inject it via job/cluster environment variables.

## 3. Import & Run the Databricks Job
Update `git_url` and `warehouse_id` in `orchestration/retailq_job.json`, then import via Databricks CLI:

```bash
databricks jobs create --json @orchestration/retailq_job.json
```

Or in the Databricks UI:
1. Navigate to **Jobs & Pipelines → Create Job**.
2. Set **Git Source** to your GitHub repo (`main` branch).
3. Add the SQL tasks in sequence (`init_unity_catalog_schemas` → `run_medallion_sql` → `deploy_metric_views` → `run_dq_validation`).
4. Configure **Schedule** (e.g., daily `0 0 6 * * ?` UTC) and **Notifications** (`On failure` / `On success`).
5. Unpause the schedule once your first manual **Run now** succeeds.
