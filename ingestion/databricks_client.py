"""Shared Databricks Workspace & SQL Warehouse connection helpers (OAuth Profile or PAT)."""

from __future__ import annotations

import os
import shutil
from pathlib import Path

from ingestion.config import RetailQConfig


def _ensure_databricks_cli_path() -> None:
    """Populate DATABRICKS_CLI_PATH if WinGet installed `databricks.exe` outside current PATH."""
    if os.environ.get("DATABRICKS_CLI_PATH") or shutil.which("databricks"):
        return
    winget_root = Path.home() / "AppData" / "Local" / "Microsoft" / "WinGet" / "Packages"
    if winget_root.exists():
        for exe in winget_root.glob("Databricks.DatabricksCLI*/databricks.exe"):
            os.environ["DATABRICKS_CLI_PATH"] = str(exe)
            return


def get_workspace_client(cfg: RetailQConfig):
    """Build a Databricks WorkspaceClient using OAuth profile or host/token."""
    from databricks.sdk import WorkspaceClient

    _ensure_databricks_cli_path()
    if cfg.databricks_profile:
        return WorkspaceClient(profile=cfg.databricks_profile)
    if cfg.databricks_host and cfg.databricks_token:
        return WorkspaceClient(host=cfg.databricks_host, token=cfg.databricks_token)
    if cfg.databricks_host:
        return WorkspaceClient(host=cfg.databricks_host)
    return WorkspaceClient()


def resolve_sql_connection_params(cfg: RetailQConfig) -> tuple[str, str]:
    """Resolve `(server_hostname, http_path)` using config or warehouse auto-discovery."""
    client = get_workspace_client(cfg)
    host = (cfg.databricks_host or client.config.host or "").rstrip("/")
    if not host:
        raise RuntimeError(
            "Databricks host not configured. Set DATABRICKS_CONFIG_PROFILE or DATABRICKS_HOST in .env."
        )
    server_hostname = host.replace("https://", "").replace("http://", "")

    http_path = cfg.databricks_http_path
    if not http_path:
        warehouses = list(client.warehouses.list())
        for wh in warehouses:
            if wh.odbc_params and wh.odbc_params.path:
                http_path = wh.odbc_params.path
                break
    if not http_path:
        raise RuntimeError(
            "DATABRICKS_HTTP_PATH is not set and no SQL Warehouse could be auto-discovered."
        )
    return server_hostname, http_path


def connect_databricks_sql(cfg: RetailQConfig):
    """Open a `databricks.sql` connection using OAuth profile (preferred) or PAT."""
    from databricks import sql as dbsql

    client = get_workspace_client(cfg)
    server_hostname, http_path = resolve_sql_connection_params(cfg)

    if cfg.databricks_token and not cfg.databricks_profile:
        return dbsql.connect(
            server_hostname=server_hostname,
            http_path=http_path,
            access_token=cfg.databricks_token,
        )

    def _credentials_provider():
        return client.config.authenticate

    return dbsql.connect(
        server_hostname=server_hostname,
        http_path=http_path,
        credentials_provider=_credentials_provider,
    )
