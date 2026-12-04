"""Repository hygiene, SQL, JSON config, and secret-safety checks."""

from __future__ import annotations

import json
import re
import unittest
from pathlib import Path

from ingestion.databricks_sql_runner import split_sql_statements

ROOT = Path(__file__).resolve().parent.parent


class TestRepoConfigsAndHygiene(unittest.TestCase):
    def test_required_files_exist(self) -> None:
        expected = [
            ".env.example",
            ".gitignore",
            "requirements.txt",
            "README.md",
            "sql/00_unity_catalog_setup.sql",
            "sql/01_neon_postgres_ddl.sql",
            "sql/02_neon_postgres_seed.sql",
            "sql/03_dq_checks.sql",
            "ingestion/fallback_ingest_to_databricks.py",
            "ingestion/neon_seed_runner.py",
            "ingestion/autoloader_transactions.py",
            "transformations/dq_rules.py",
            "transformations/sdp_medallion_pipeline.py",
            "transformations/medallion_sql_fallback.sql",
            "semantic_and_bi/01_metric_views.sql",
            "semantic_and_bi/02_dashboard_queries.sql",
            "semantic_and_bi/dashboard_spec.lvdash.json",
            "semantic_and_bi/genie_space_guide.md",
            "orchestration/retailq_job.json",
            "orchestration/setup_and_deploy.md",
        ]
        for rel in expected:
            self.assertTrue((ROOT / rel).exists(), f"Missing expected repository file: {rel}")

    def test_json_configs_are_valid(self) -> None:
        for rel in (
            "orchestration/retailq_job.json",
            "semantic_and_bi/dashboard_spec.lvdash.json",
        ):
            data = json.loads((ROOT / rel).read_text(encoding="utf-8"))
            self.assertIsInstance(data, dict)

        job = json.loads((ROOT / "orchestration/retailq_job.json").read_text(encoding="utf-8"))
        task_keys = {t["task_key"] for t in job["tasks"]}
        self.assertEqual(
            task_keys,
            {
                "init_unity_catalog_schemas",
                "ingest_sources_fallback",
                "run_medallion_sql",
                "deploy_metric_views",
                "run_dq_validation",
            },
        )

    def test_metric_views_sql_splitter_preserves_yaml_blocks(self) -> None:
        sql_text = (ROOT / "semantic_and_bi/01_metric_views.sql").read_text(encoding="utf-8")
        stmts = split_sql_statements(sql_text)
        # USE CATALOG + 2 base views + 2 metric views
        self.assertEqual(len(stmts), 5)
        self.assertIn("WITH METRICS LANGUAGE YAML", stmts[3])
        self.assertIn("WITH METRICS LANGUAGE YAML", stmts[4])

    def test_no_real_secrets_committed(self) -> None:
        token_pattern = re.compile(r"dapi[a-f0-9]{20,}", re.IGNORECASE)
        for path in ROOT.rglob("*"):
            if not path.is_file() or ".git" in path.parts or "__pycache__" in path.parts:
                continue
            if path.suffix in {".py", ".sql", ".json", ".md", ".example"}:
                content = path.read_text(encoding="utf-8", errors="ignore")
                self.assertIsNone(
                    token_pattern.search(content),
                    f"Potential real Databricks PAT found in {path}",
                )


if __name__ == "__main__":
    unittest.main()
