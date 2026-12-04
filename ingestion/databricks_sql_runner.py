"""Execute Databricks SQL script files safely (preserving $$ ... $$ YAML blocks)."""

from __future__ import annotations

import argparse
from pathlib import Path

from ingestion.config import load_config
from ingestion.databricks_client import connect_databricks_sql


def split_sql_statements(sql_text: str) -> list[str]:
    """Split SQL text on semicolons outside `--` comments, single quotes, and `$$` blocks."""
    statements: list[str] = []
    buf: list[str] = []
    i = 0
    n = len(sql_text)
    in_single_quote = False
    in_dollar_quote = False

    while i < n:
        ch = sql_text[i]
        nxt = sql_text[i + 1] if i + 1 < n else ""

        if not in_single_quote and not in_dollar_quote and ch == "-" and nxt == "-":
            while i < n and sql_text[i] != "\n":
                i += 1
            continue

        if not in_single_quote and ch == "$" and nxt == "$":
            in_dollar_quote = not in_dollar_quote
            buf.append("$$")
            i += 2
            continue

        if not in_dollar_quote and ch == "'":
            in_single_quote = not in_single_quote
            buf.append(ch)
            i += 1
            continue

        if not in_single_quote and not in_dollar_quote and ch == ";":
            stmt = "".join(buf).strip()
            if stmt:
                statements.append(stmt)
            buf = []
            i += 1
            continue

        buf.append(ch)
        i += 1

    trailing = "".join(buf).strip()
    if trailing:
        statements.append(trailing)
    return statements


def run_sql_files(files: list[Path], print_results: bool = False) -> None:
    """Execute one or more SQL files sequentially against Databricks SQL Warehouse."""
    cfg = load_config()
    with connect_databricks_sql(cfg) as conn:
        with conn.cursor() as cursor:
            for sql_file in files:
                if not sql_file.exists():
                    raise FileNotFoundError(f"SQL file not found: {sql_file}")
                statements = split_sql_statements(sql_file.read_text(encoding="utf-8"))
                print(f"[Databricks SQL] Running {sql_file} ({len(statements)} statement(s))...")
                for idx, stmt in enumerate(statements, start=1):
                    cursor.execute(stmt)
                    if print_results and cursor.description:
                        cols = [d[0] for d in cursor.description]
                        rows = cursor.fetchall()
                        print(f"  Result #{idx}: {cols}")
                        for row in rows:
                            print(f"    {tuple(row)}")


def main() -> None:
    parser = argparse.ArgumentParser(description="Run RetailQ Databricks SQL scripts.")
    parser.add_argument("files", nargs="+", type=Path, help="SQL script paths to execute in order.")
    parser.add_argument("--print-results", action="store_true", help="Print query result rows.")
    args = parser.parse_args()
    run_sql_files(args.files, print_results=args.print_results)


if __name__ == "__main__":
    main()
