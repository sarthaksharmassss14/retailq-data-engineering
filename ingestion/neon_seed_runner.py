"""Seed Neon Postgres (`neondb`) with DDL and sample + DQ test rows."""

from __future__ import annotations

import argparse
from pathlib import Path

from ingestion.config import load_config


def run_sql_file(cursor, sql_path: Path) -> None:
    """Execute a SQL script file using an open psycopg2 cursor."""
    if not sql_path.exists():
        raise FileNotFoundError(f"SQL file not found: {sql_path}")
    sql_text = sql_path.read_text(encoding="utf-8")
    cursor.execute(sql_text)


def seed_neon(sql_dir: Path = Path("sql")) -> dict[str, int]:
    """Apply DDL and seed scripts to Neon Postgres and return table row counts."""
    import psycopg2

    cfg = load_config()
    if not cfg.neon_database_url:
        raise RuntimeError(
            "NEON_DATABASE_URL is not set. Copy .env.example to .env and provide your Neon connection string."
        )

    ddl_path = sql_dir / "01_neon_postgres_ddl.sql"
    seed_path = sql_dir / "02_neon_postgres_seed.sql"

    with psycopg2.connect(cfg.neon_database_url) as conn:
        with conn.cursor() as cur:
            run_sql_file(cur, ddl_path)
            run_sql_file(cur, seed_path)

            counts: dict[str, int] = {}
            for table in ("product_catalog", "inventory"):
                cur.execute(f"SELECT COUNT(*) FROM {table};")
                counts[table] = int(cur.fetchone()[0])
        conn.commit()
    return counts


def main() -> None:
    parser = argparse.ArgumentParser(description="Provision & seed RetailQ tables in Neon Postgres.")
    parser.add_argument("--sql-dir", type=Path, default=Path("sql"), help="Directory containing SQL scripts.")
    args = parser.parse_args()

    counts = seed_neon(args.sql_dir)
    for table, count in counts.items():
        print(f"[Neon] {table}: {count} rows ready")


if __name__ == "__main__":
    main()
