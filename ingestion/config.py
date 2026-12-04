"""Environment configuration loader for RetailQ ingestion pipelines."""

from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv


@dataclass(frozen=True)
class RetailQConfig:
    """Typed configuration loaded from environment variables."""

    neon_database_url: str
    databricks_host: str
    databricks_token: str
    databricks_http_path: str
    databricks_profile: str
    catalog: str
    bronze_schema: str
    silver_schema: str
    gold_schema: str
    semantic_schema: str
    volume_path: str
    sf_username: str
    sf_password: str
    sf_security_token: str
    sf_domain: str
    transactions_sample_dir: Path
    salesforce_sample_dir: Path
    watermark_state_file: Path

    @property
    def has_salesforce_credentials(self) -> bool:
        return bool(self.sf_username and self.sf_password and self.sf_security_token)

    def fq_table(self, layer: str, table_name: str) -> str:
        """Return fully qualified Unity Catalog table name."""
        schema_map = {
            "bronze": self.bronze_schema,
            "silver": self.silver_schema,
            "gold": self.gold_schema,
            "semantic": self.semantic_schema,
        }
        schema = schema_map.get(layer)
        if not schema:
            raise ValueError(f"Unsupported layer '{layer}'. Expected one of {list(schema_map)}.")
        return f"{self.catalog}.{schema}.{table_name}"


def load_config(env_file: str | Path | None = None) -> RetailQConfig:
    """Load environment variables from `.env` (if present) and build RetailQConfig."""
    if env_file:
        load_dotenv(dotenv_path=env_file, override=False)
    else:
        load_dotenv(override=False)

    catalog = os.getenv("DATABRICKS_CATALOG", "workspace").strip()
    bronze_schema = os.getenv("DATABRICKS_BRONZE_SCHEMA", "retailq_bronze").strip()

    return RetailQConfig(
        neon_database_url=os.getenv("NEON_DATABASE_URL", "").strip(),
        databricks_host=os.getenv("DATABRICKS_HOST", "").strip().rstrip("/"),
        databricks_token=os.getenv("DATABRICKS_TOKEN", "").strip(),
        databricks_http_path=os.getenv("DATABRICKS_HTTP_PATH", "").strip(),
        databricks_profile=os.getenv("DATABRICKS_CONFIG_PROFILE", "").strip(),
        catalog=catalog,
        bronze_schema=bronze_schema,
        silver_schema=os.getenv("DATABRICKS_SILVER_SCHEMA", "retailq_silver").strip(),
        gold_schema=os.getenv("DATABRICKS_GOLD_SCHEMA", "retailq_gold").strip(),
        semantic_schema=os.getenv("DATABRICKS_SEMANTIC_SCHEMA", "retailq_semantic").strip(),
        volume_path=os.getenv(
            "DATABRICKS_VOLUME_PATH", f"/Volumes/{catalog}/{bronze_schema}/transactions_raw"
        ).strip(),
        sf_username=os.getenv("SF_USERNAME", "").strip(),
        sf_password=os.getenv("SF_PASSWORD", "").strip(),
        sf_security_token=os.getenv("SF_SECURITY_TOKEN", "").strip(),
        sf_domain=os.getenv("SF_DOMAIN", "login").strip() or "login",
        transactions_sample_dir=Path(os.getenv("TRANSACTIONS_SAMPLE_DIR", "data/sample")),
        salesforce_sample_dir=Path(os.getenv("SALESFORCE_SAMPLE_DIR", "data/sample")),
        watermark_state_file=Path(
            os.getenv("WATERMARK_STATE_FILE", ".databricks/watermarks.json")
        ),
    )
