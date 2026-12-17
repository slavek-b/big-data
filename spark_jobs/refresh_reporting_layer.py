"""Airflow task `refresh_reporting_layer`: verify what the Streamlit app reads, then signal it.

The app queries Delta tables live (DuckDB `delta_scan`) and caches results per Delta version, so
there is no copy to rebuild. This task:
1. checks that every Gold mart and `dq_audit_results` exists and is non-empty (fails otherwise),
2. writes `<lakehouse>/reporting/last_refresh.json` (batch date, run id, time, Delta version and
   row count of each table); the app shows it in the sidebar.
"""

from __future__ import annotations

import argparse
import json
import os
from datetime import datetime, timezone
from pathlib import Path

from delta.tables import DeltaTable
from pyspark.sql import SparkSession

from spark_jobs.common import silver_io
from spark_jobs.common.spark_session import get_lakehouse_root, get_spark_session
from spark_jobs.dq_gate import EXPECTED_TABLES

MARKER = Path("reporting") / "last_refresh.json"  # read by `reporting.db.read_refresh_marker`


class ReportingRefreshError(RuntimeError):
    """A table the reporting layer reads is missing or empty."""


def table_paths(lakehouse_root: str | None) -> dict[str, str]:
    paths = {t: silver_io.table_path(lakehouse_root, "gold", t) for t in EXPECTED_TABLES["gold"]}
    paths["dq_audit_results"] = silver_io.audit_path(lakehouse_root)
    return paths


def table_status(spark: SparkSession, lakehouse_root: str | None) -> dict[str, dict[str, int]]:
    """Delta version and row count of every reporting table; raises if one is missing/empty."""
    status, problems = {}, []
    for table, path in table_paths(lakehouse_root).items():
        if not silver_io.delta_exists(spark, path):
            problems.append(f"{table}: not built")
            continue
        version = DeltaTable.forPath(spark, path).history(1).first()["version"]
        rows = silver_io.read_delta(spark, path).count()
        if rows == 0:
            problems.append(f"{table}: empty")
        status[table] = {"delta_version": int(version), "rows": rows}
    if problems:
        raise ReportingRefreshError("Reporting layer not ready - " + "; ".join(problems))
    return status


def write_marker(lakehouse_root: str | None, payload: dict) -> Path:
    """Write the marker atomically, readable/writable for every container user."""
    marker = Path(get_lakehouse_root(lakehouse_root)) / MARKER
    if not marker.parent.exists():  # created by whichever container user runs first
        marker.parent.mkdir(parents=True)
        # spark (uid 185) and airflow (uid 50000) both rewrite the marker, so the
        # directory must be world-writable; it only ever holds this one JSON file.
        os.chmod(marker.parent, 0o777)  # nosemgrep
    tmp = marker.with_suffix(".tmp")
    tmp.write_text(json.dumps(payload, indent=2), encoding="utf-8")
    tmp.replace(marker)  # rename needs only directory write access; file stays 0644
    return marker


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> dict:
    payload = {
        "batch_date": batch_date,
        "run_id": silver_io.resolve_run_id(run_id, batch_date),
        "refreshed_at": datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC"),
        "tables": table_status(spark, lakehouse_root),
    }
    write_marker(lakehouse_root, payload)
    return payload


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Verify Gold & DQ tables, signal Streamlit.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("refresh-reporting-layer")
    try:
        print(json.dumps(run(spark, args.batch_date, args.lakehouse_root, args.run_id), indent=2))
    finally:
        spark.stop()
