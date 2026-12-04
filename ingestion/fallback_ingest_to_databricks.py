"""Databricks Free Edition fallback ingestion: Neon Postgres + Salesforce + Transactions.

Supports incremental watermark extraction from Neon Postgres, live Salesforce or
sample CSV fallback for CRM entities, Unity Catalog Volume uploads for Auto Loader,
and direct Bronze Delta loading via `databricks-sql-connector`.
"""

from __future__ import annotations

import argparse
import csv
import json
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from ingestion.config import RetailQConfig, load_config
from ingestion.databricks_client import connect_databricks_sql, get_workspace_client


@dataclass(frozen=True)
class TableSpec:
    """Defines extraction and Bronze target mapping for an ingested table."""

    name: str
    primary_key: str
    watermark_col: str
    ddl_columns: tuple[tuple[str, str], ...]


PRODUCT_SPEC = TableSpec(
    name="product_catalog",
    primary_key="product_id",
    watermark_col="updated_at",
    ddl_columns=(
        ("product_id", "STRING"),
        ("product_name", "STRING"),
        ("category", "STRING"),
        ("subcategory", "STRING"),
        ("brand", "STRING"),
        ("unit_price", "DOUBLE"),
        ("supplier_name", "STRING"),
        ("launch_date", "DATE"),
        ("is_active", "BOOLEAN"),
        ("updated_at", "TIMESTAMP"),
        ("_ingested_at", "TIMESTAMP"),
        ("_source_system", "STRING"),
    ),
)

INVENTORY_SPEC = TableSpec(
    name="inventory",
    primary_key="inventory_id",
    watermark_col="last_stock_update",
    ddl_columns=(
        ("inventory_id", "STRING"),
        ("product_id", "STRING"),
        ("store_id", "STRING"),
        ("stock_quantity", "INT"),
        ("reorder_level", "INT"),
        ("warehouse_location", "STRING"),
        ("last_stock_update", "TIMESTAMP"),
        ("_ingested_at", "TIMESTAMP"),
        ("_source_system", "STRING"),
    ),
)

SF_ACCOUNT_SPEC = TableSpec(
    name="sf_account",
    primary_key="Id",
    watermark_col="LastModifiedDate",
    ddl_columns=(
        ("Id", "STRING"),
        ("Name", "STRING"),
        ("Type", "STRING"),
        ("Industry", "STRING"),
        ("BillingCity", "STRING"),
        ("BillingState", "STRING"),
        ("BillingCountry", "STRING"),
        ("AnnualRevenue", "DOUBLE"),
        ("Segment", "STRING"),
        ("LastModifiedDate", "TIMESTAMP"),
        ("_ingested_at", "TIMESTAMP"),
        ("_source_system", "STRING"),
    ),
)

SF_OPPORTUNITY_SPEC = TableSpec(
    name="sf_opportunity",
    primary_key="Id",
    watermark_col="LastModifiedDate",
    ddl_columns=(
        ("Id", "STRING"),
        ("AccountId", "STRING"),
        ("Name", "STRING"),
        ("StageName", "STRING"),
        ("Amount", "DOUBLE"),
        ("CloseDate", "DATE"),
        ("Probability", "DOUBLE"),
        ("LastModifiedDate", "TIMESTAMP"),
        ("_ingested_at", "TIMESTAMP"),
        ("_source_system", "STRING"),
    ),
)

TRANSACTIONS_SPEC = TableSpec(
    name="transactions",
    primary_key="transaction_id",
    watermark_col="transaction_ts",
    ddl_columns=(
        ("transaction_id", "STRING"),
        ("transaction_ts", "TIMESTAMP"),
        ("store_id", "STRING"),
        ("account_id", "STRING"),
        ("product_id", "STRING"),
        ("quantity", "INT"),
        ("unit_price", "DOUBLE"),
        ("discount_amount", "DOUBLE"),
        ("payment_method", "STRING"),
        ("channel", "STRING"),
        ("_ingested_at", "TIMESTAMP"),
        ("_source_system", "STRING"),
    ),
)


def load_watermarks(path: Path) -> dict[str, str]:
    """Read persisted incremental watermarks from disk."""
    if not path.exists():
        return {}
    return json.loads(path.read_text(encoding="utf-8"))


def save_watermarks(path: Path, watermarks: dict[str, str]) -> None:
    """Persist incremental watermarks to disk."""
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(watermarks, indent=2, sort_keys=True), encoding="utf-8")


def _utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def _serialize_value(val: Any) -> Any:
    if isinstance(val, datetime):
        return val.astimezone(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    if hasattr(val, "isoformat"):
        return val.isoformat()
    return val


def extract_neon_table(
    neon_url: str, spec: TableSpec, since_ts: str | None = None
) -> list[dict[str, Any]]:
    """Extract rows from a Neon Postgres table incrementally via watermark column."""
    import psycopg2
    import psycopg2.extras

    cols = [name for name, _ in spec.ddl_columns if not name.startswith("_")]
    col_sql = ", ".join(cols)
    query = f"SELECT {col_sql} FROM {spec.name}"
    params: tuple[Any, ...] = ()
    if since_ts:
        query += f" WHERE {spec.watermark_col} > %s"
        params = (since_ts,)
    query += f" ORDER BY {spec.watermark_col} ASC"

    ingested_at = _utc_now_iso()
    with psycopg2.connect(neon_url) as conn:
        with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
            cur.execute(query, params)
            rows = []
            for rec in cur.fetchall():
                item = {k: _serialize_value(v) for k, v in dict(rec).items()}
                item["_ingested_at"] = ingested_at
                item["_source_system"] = "neon_postgres"
                rows.append(item)
    return rows


def extract_salesforce_object(
    cfg: RetailQConfig, object_name: str, spec: TableSpec
) -> list[dict[str, Any]]:
    """Extract Salesforce Account/Opportunity from live org or sample CSV fallback."""
    ingested_at = _utc_now_iso()
    if cfg.has_salesforce_credentials:
        from simple_salesforce import Salesforce

        sf = Salesforce(
            username=cfg.sf_username,
            password=cfg.sf_password,
            security_token=cfg.sf_security_token,
            domain=cfg.sf_domain,
        )
        fields = [name for name, _ in spec.ddl_columns if not name.startswith("_")]
        soql = f"SELECT {', '.join(fields)} FROM {object_name}"
        result = sf.query_all(soql)
        rows = []
        for rec in result.get("records", []):
            item = {field: rec.get(field) for field in fields}
            item["_ingested_at"] = ingested_at
            item["_source_system"] = "salesforce_api"
            rows.append(item)
        return rows

    csv_name = "salesforce_accounts.csv" if object_name == "Account" else "salesforce_opportunities.csv"
    csv_path = cfg.salesforce_sample_dir / csv_name
    if not csv_path.exists():
        raise FileNotFoundError(f"Salesforce fallback CSV not found: {csv_path}")

    rows = []
    with csv_path.open("r", encoding="utf-8", newline="") as handle:
        for rec in csv.DictReader(handle):
            item: dict[str, Any] = dict(rec)
            for col_name, col_type in spec.ddl_columns:
                if col_name.startswith("_") or col_name not in item:
                    continue
                if item[col_name] == "":
                    item[col_name] = None
                elif col_type == "DOUBLE" and item[col_name] is not None:
                    item[col_name] = float(item[col_name])
                elif col_type == "INT" and item[col_name] is not None:
                    item[col_name] = int(item[col_name])
            item["_ingested_at"] = ingested_at
            item["_source_system"] = "salesforce_sample_csv"
            rows.append(item)
    return rows


def extract_sample_transactions(sample_dir: Path) -> list[dict[str, Any]]:
    """Read local JSON-lines transaction batch files into standardized Bronze rows."""
    ingested_at = _utc_now_iso()
    rows: list[dict[str, Any]] = []
    for json_file in sorted(sample_dir.glob("transactions_*.json")):
        with json_file.open("r", encoding="utf-8") as handle:
            for line in handle:
                stripped = line.strip()
                if not stripped:
                    continue
                rec = json.loads(stripped)
                rec["_ingested_at"] = ingested_at
                rec["_source_system"] = f"file:{json_file.name}"
                rows.append(rec)
    return rows


def upload_transactions_to_volume(cfg: RetailQConfig) -> list[str]:
    """Upload transaction JSON files to Databricks Unity Catalog Volume for Auto Loader."""
    client = get_workspace_client(cfg)
    uploaded: list[str] = []
    for json_file in sorted(cfg.transactions_sample_dir.glob("transactions_*.json")):
        target_path = f"{cfg.volume_path.rstrip('/')}/{json_file.name}"
        with json_file.open("rb") as handle:
            client.files.upload(target_path, handle, overwrite=True)
        uploaded.append(target_path)
    return uploaded


def _ensure_schema_and_table(cursor, cfg: RetailQConfig, spec: TableSpec) -> str:
    fq_table = cfg.fq_table("bronze", spec.name)
    cursor.execute(f"CREATE SCHEMA IF NOT EXISTS {cfg.catalog}.{cfg.bronze_schema}")
    cols_ddl = ",\n  ".join(f"{name} {dtype}" for name, dtype in spec.ddl_columns)
    cursor.execute(f"CREATE TABLE IF NOT EXISTS {fq_table} (\n  {cols_ddl}\n) USING DELTA")
    return fq_table


def _format_sql_literal(value: Any, col_type: str) -> str:
    if value is None:
        return "NULL"
    if col_type == "BOOLEAN":
        return "TRUE" if bool(value) else "FALSE"
    if col_type in ("INT", "DOUBLE"):
        return str(value)
    escaped = str(value).replace("'", "''")
    if col_type == "DATE":
        return f"DATE '{escaped}'"
    if col_type == "TIMESTAMP":
        return f"TIMESTAMP '{escaped}'"
    return f"'{escaped}'"


def load_rows_into_databricks_bronze(
    cursor, cfg: RetailQConfig, spec: TableSpec, rows: list[dict[str, Any]], batch_size: int = 100
) -> int:
    """Ensure target Bronze table exists and append/merge extracted rows in batches."""
    fq_table = _ensure_schema_and_table(cursor, cfg, spec)
    if not rows:
        return 0

    col_names = [name for name, _ in spec.ddl_columns]
    col_types = dict(spec.ddl_columns)
    cols_sql = ", ".join(col_names)

    for idx in range(0, len(rows), batch_size):
        chunk = rows[idx : idx + batch_size]
        value_tuples = []
        for row in chunk:
            literals = [_format_sql_literal(row.get(col), col_types[col]) for col in col_names]
            value_tuples.append(f"({', '.join(literals)})")
        values_sql = ",\n  ".join(value_tuples)

        # Upsert for keyed entity tables; append for raw transaction events (deduped in Silver)
        if spec.name == "transactions":
            cursor.execute(f"INSERT INTO {fq_table} ({cols_sql}) VALUES\n  {values_sql}")
        else:
            src_alias = "src"
            tgt_alias = "tgt"
            set_clause = ", ".join(
                f"{tgt_alias}.{col} = {src_alias}.{col}"
                for col in col_names
                if col != spec.primary_key
            )
            insert_cols = ", ".join(col_names)
            insert_vals = ", ".join(f"{src_alias}.{col}" for col in col_names)
            merge_sql = f"""
            MERGE INTO {fq_table} AS {tgt_alias}
            USING (
                SELECT * FROM VALUES
                {values_sql}
                AS t({cols_sql})
            ) AS {src_alias}
            ON {tgt_alias}.{spec.primary_key} = {src_alias}.{spec.primary_key}
            WHEN MATCHED THEN UPDATE SET {set_clause}
            WHEN NOT MATCHED THEN INSERT ({insert_cols}) VALUES ({insert_vals})
            """
            cursor.execute(merge_sql)
    return len(rows)


def run_ingestion(
    *,
    dry_run: bool = False,
    full_refresh: bool = False,
    upload_volume: bool = False,
    skip_neon: bool = False,
) -> dict[str, int]:
    """Execute the RetailQ multi-source Bronze ingestion pipeline."""
    cfg = load_config()
    watermarks = {} if full_refresh else load_watermarks(cfg.watermark_state_file)
    extracted: dict[str, tuple[TableSpec, list[dict[str, Any]]]] = {}

    if not skip_neon:
        if not cfg.neon_database_url:
            raise RuntimeError(
                "NEON_DATABASE_URL is missing. Set it in .env or pass --skip-neon for sample-only dry runs."
            )
        for spec in (PRODUCT_SPEC, INVENTORY_SPEC):
            rows = extract_neon_table(
                cfg.neon_database_url, spec, since_ts=watermarks.get(spec.name)
            )
            extracted[spec.name] = (spec, rows)

    extracted["sf_account"] = (
        SF_ACCOUNT_SPEC,
        extract_salesforce_object(cfg, "Account", SF_ACCOUNT_SPEC),
    )
    extracted["sf_opportunity"] = (
        SF_OPPORTUNITY_SPEC,
        extract_salesforce_object(cfg, "Opportunity", SF_OPPORTUNITY_SPEC),
    )
    extracted["transactions"] = (
        TRANSACTIONS_SPEC,
        extract_sample_transactions(cfg.transactions_sample_dir),
    )

    counts = {name: len(rows) for name, (_, rows) in extracted.items()}
    if dry_run:
        return counts

    if upload_volume:
        uploaded = upload_transactions_to_volume(cfg)
        print(f"[Databricks Volume] Uploaded {len(uploaded)} transaction file(s) to {cfg.volume_path}")

    with connect_databricks_sql(cfg) as conn:
        with conn.cursor() as cursor:
            for name, (spec, rows) in extracted.items():
                loaded = load_rows_into_databricks_bronze(cursor, cfg, spec, rows)
                if rows:
                    max_wm = max(
                        str(r[spec.watermark_col])
                        for r in rows
                        if r.get(spec.watermark_col) is not None
                    )
                    watermarks[name] = max_wm
                print(f"[Databricks Bronze] {cfg.fq_table('bronze', name)}: {loaded} rows processed")

    save_watermarks(cfg.watermark_state_file, watermarks)
    return counts


def main() -> None:
    parser = argparse.ArgumentParser(
        description="RetailQ Databricks Free Edition fallback ingestion runner."
    )
    parser.add_argument("--dry-run", action="store_true", help="Extract & summarize counts without writing to Databricks.")
    parser.add_argument("--full-refresh", action="store_true", help="Ignore saved watermarks and re-extract all Neon rows.")
    parser.add_argument("--upload-volume", action="store_true", help="Also upload transaction JSON files to Unity Catalog Volume.")
    parser.add_argument("--skip-neon", action="store_true", help="Skip Neon Postgres extraction (useful for offline sample validation).")
    args = parser.parse_args()

    counts = run_ingestion(
        dry_run=args.dry_run,
        full_refresh=args.full_refresh,
        upload_volume=args.upload_volume,
        skip_neon=args.skip_neon,
    )
    prefix = "[DRY RUN]" if args.dry_run else "[COMPLETED]"
    for name, count in counts.items():
        print(f"{prefix} {name}: {count} rows")


if __name__ == "__main__":
    main()
