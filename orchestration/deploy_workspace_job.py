"""Upload RetailQ SQL scripts to Databricks Workspace and deploy a Lakeflow SQL Job.

Provides a zero-GitHub-setup alternative on Databricks Free Edition: uploads
the SQL pipeline files into `/Workspace/Users/<current_user>/retailq/` and
creates a multi-task Serverless SQL Warehouse Job ready to run on schedule.
"""

from __future__ import annotations

import argparse
import base64
import json
from pathlib import Path

from ingestion.config import load_config
from ingestion.databricks_client import get_workspace_client, resolve_sql_connection_params

SQL_ASSETS: tuple[str, ...] = (
    "sql/00_unity_catalog_setup.sql",
    "transformations/medallion_sql_fallback.sql",
    "semantic_and_bi/01_metric_views.sql",
    "sql/03_dq_checks.sql",
)


def upload_sql_assets(client, workspace_root: str) -> dict[str, str]:
    """Upload SQL scripts to Databricks Workspace files and return remote paths."""
    from databricks.sdk.service.workspace import ImportFormat

    client.workspace.mkdirs(workspace_root)
    remote_paths: dict[str, str] = {}
    for rel_path in SQL_ASSETS:
        local_file = Path(rel_path)
        remote_dir = f"{workspace_root}/{local_file.parent.as_posix()}"
        client.workspace.mkdirs(remote_dir)
        remote_path = f"{workspace_root}/{local_file.as_posix()}"
        encoded = base64.b64encode(local_file.read_bytes()).decode("ascii")
        client.workspace.import_(
            path=remote_path,
            content=encoded,
            format=ImportFormat.AUTO,
            overwrite=True,
        )
        remote_paths[rel_path] = remote_path
    return remote_paths


def deploy_job(run_now: bool = False) -> tuple[int, int | None]:
    """Upload SQL files and create the RetailQ Lakeflow Job in Databricks."""
    from databricks.sdk.service.jobs import (
        CronSchedule,
        JobEmailNotifications,
        PauseStatus,
        Source,
        SqlTask,
        SqlTaskFile,
        Task,
        TaskDependency,
    )

    cfg = load_config()
    client = get_workspace_client(cfg)
    me = client.current_user.me()
    user_name = me.user_name
    _, http_path = resolve_sql_connection_params(cfg)
    warehouse_id = http_path.rstrip("/").split("/")[-1]

    workspace_root = f"/Workspace/Users/{user_name}/retailq"
    remote_paths = upload_sql_assets(client, workspace_root)

    tasks = [
        Task(
            task_key="init_unity_catalog_schemas",
            description="Create Bronze, Silver, Gold, Semantic schemas and Volume.",
            sql_task=SqlTask(
                warehouse_id=warehouse_id,
                file=SqlTaskFile(
                    path=remote_paths["sql/00_unity_catalog_setup.sql"],
                    source=Source.WORKSPACE,
                ),
            ),
        ),
        Task(
            task_key="run_medallion_sql",
            description="Execute Bronze -> Silver (DQ + SCD1/SCD2) -> Gold Star Schema.",
            depends_on=[TaskDependency(task_key="init_unity_catalog_schemas")],
            sql_task=SqlTask(
                warehouse_id=warehouse_id,
                file=SqlTaskFile(
                    path=remote_paths["transformations/medallion_sql_fallback.sql"],
                    source=Source.WORKSPACE,
                ),
            ),
        ),
        Task(
            task_key="deploy_metric_views",
            description="Refresh Gold analytical views and Unity Catalog Metric Views.",
            depends_on=[TaskDependency(task_key="run_medallion_sql")],
            sql_task=SqlTask(
                warehouse_id=warehouse_id,
                file=SqlTaskFile(
                    path=remote_paths["semantic_and_bi/01_metric_views.sql"],
                    source=Source.WORKSPACE,
                ),
            ),
        ),
        Task(
            task_key="run_dq_validation",
            description="Run post-pipeline DQ reconciliation and Gold integrity assertions.",
            depends_on=[TaskDependency(task_key="deploy_metric_views")],
            sql_task=SqlTask(
                warehouse_id=warehouse_id,
                file=SqlTaskFile(
                    path=remote_paths["sql/03_dq_checks.sql"],
                    source=Source.WORKSPACE,
                ),
            ),
        ),
    ]

    job_name = "RetailQ_End_to_End_Lakehouse_Pipeline"
    existing_id = None
    for existing in client.jobs.list(name=job_name):
        existing_id = existing.job_id
        break

    schedule = CronSchedule(
        quartz_cron_expression="0 0 6 * * ?",
        timezone_id="UTC",
        pause_status=PauseStatus.PAUSED,
    )
    notifications = JobEmailNotifications(
        on_failure=[user_name],
        no_alert_for_skipped_runs=True,
    )

    if existing_id is not None:
        from databricks.sdk.service.jobs import JobSettings

        client.jobs.reset(
            job_id=existing_id,
            new_settings=JobSettings(
                name=job_name,
                tasks=tasks,
                schedule=schedule,
                email_notifications=notifications,
                max_concurrent_runs=1,
            ),
        )
        job_id = existing_id
    else:
        created = client.jobs.create(
            name=job_name,
            tasks=tasks,
            schedule=schedule,
            email_notifications=notifications,
            max_concurrent_runs=1,
        )
        job_id = created.job_id

    run_id = None
    if run_now:
        run_resp = client.jobs.run_now(job_id=job_id)
        run_id = run_resp.run_id

    print(json.dumps({"job_id": job_id, "run_id": run_id, "workspace_root": workspace_root}))
    return job_id, run_id


def main() -> None:
    parser = argparse.ArgumentParser(description="Deploy RetailQ Lakeflow SQL Job to Databricks.")
    parser.add_argument("--run-now", action="store_true", help="Trigger an immediate job run.")
    args = parser.parse_args()
    deploy_job(run_now=args.run_now)


if __name__ == "__main__":
    main()
