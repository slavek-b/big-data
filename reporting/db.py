"""DuckDB helper utilities for reading Delta Lake tables in the Reporting Layer."""

import json
import os
from collections.abc import Mapping
from pathlib import Path

import duckdb
import pandas as pd

REFRESH_MARKER = "reporting/last_refresh.json"


def get_lakehouse_root() -> Path:
    """Return the configured local lakehouse directory path."""
    return Path(os.getenv("LAKEHOUSE_ROOT", "./lakehouse"))


def resolve_table_path(relative_path: str) -> Path:
    """Resolve a relative layer/table path inside the lakehouse root."""
    return get_lakehouse_root() / relative_path


def table_exists(relative_path: str) -> bool:
    """Check whether a Delta Lake table exists at the given relative path."""
    table_dir = resolve_table_path(relative_path)
    return (table_dir / "_delta_log").is_dir()


def _connect_with_delta() -> duckdb.DuckDBPyConnection:
    """Open an in-memory DuckDB connection with the Delta extension loaded."""
    conn = duckdb.connect(":memory:")
    try:
        conn.execute("LOAD delta;")
    except duckdb.Error:
        conn.execute("INSTALL delta; LOAD delta;")
    return conn


def _delta_scan_sql(table_dir: Path) -> str:
    """Return a properly escaped SQL `delta_scan(...)` expression."""
    escaped = table_dir.resolve().as_posix().replace("'", "''")
    return f"delta_scan('{escaped}')"


def get_table_row_count(relative_path: str) -> int | None:
    """Return the row count of a Delta table, or None if it has not been created yet."""
    if not table_exists(relative_path):
        return None
    table_dir = resolve_table_path(relative_path)
    with _connect_with_delta() as conn:
        result = conn.execute(f"SELECT COUNT(*) FROM {_delta_scan_sql(table_dir)}").fetchone()
    return int(result[0]) if result is not None else 0


def read_delta_table(relative_path: str, limit: int | None = None) -> pd.DataFrame | None:
    """Read a Delta table into a pandas DataFrame, or return None if missing."""
    if not table_exists(relative_path):
        return None
    table_dir = resolve_table_path(relative_path)
    query = f"SELECT * FROM {_delta_scan_sql(table_dir)}"
    if limit is not None:
        query += f" LIMIT {int(limit)}"
    with _connect_with_delta() as conn:
        return conn.execute(query).df()


def delta_version(relative_path: str) -> int | None:
    """Latest committed Delta version (used as a cache key: new commit -> fresh data)."""
    log_dir = resolve_table_path(relative_path) / "_delta_log"
    if not log_dir.is_dir():
        return None
    versions = [int(p.stem) for p in log_dir.glob("*.json") if p.stem.isdigit()]
    return max(versions, default=None)


def query_tables(sql: str, tables: Mapping[str, str]) -> pd.DataFrame | None:
    """Run `sql` whose `{alias}` placeholders become `delta_scan(...)` of the given tables.

    Returns None when any of the tables has not been built yet.
    """
    if not all(table_exists(path) for path in tables.values()):
        return None
    scans = {alias: _delta_scan_sql(resolve_table_path(path)) for alias, path in tables.items()}
    with _connect_with_delta() as conn:
        return conn.execute(sql.format(**scans)).df()


def read_refresh_marker() -> dict | None:
    """Metadata written by the Airflow `refresh_reporting_layer` task, if present."""
    marker = get_lakehouse_root() / REFRESH_MARKER
    if not marker.is_file():
        return None
    return json.loads(marker.read_text(encoding="utf-8"))
