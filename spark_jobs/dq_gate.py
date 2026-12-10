"""Layer DQ gates for the Airflow DAG: `dq_bronze_gate`, `dq_silver_gate`, `dq_gold_gate`.

- bronze: evaluates `non_empty_partition` for the mandatory daily Bronze tables (an empty weekend
  `fx_rates` partition is allowed), persists the results to `dq_audit_results` and fails on any
  hard failure. The Silver jobs evaluate the same check later, so the audit row is just replaced.
- silver / gold: the jobs already persist their own checks (and raise on hard failures). The gate
  re-reads `dq_audit_results` for the batch date and fails when
  (a) any ERROR check of the gated layers has status FAIL, or
  (b) an expected table has no audit rows at all (a job was skipped or never ran).
  WARN results are listed in the log but never block the pipeline.
Note: `run_silver_range.py` builds the dimension tables only for its end date, so a Silver gate
for an older backfilled day reports them as missing - gate the days that ran through the DAG.
"""

from __future__ import annotations

import argparse
from collections.abc import Sequence

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from dq.checks import check_non_empty_partition
from dq.framework import DQGateFailedError
from spark_jobs.common import silver_io
from spark_jobs.common.spark_session import get_spark_session

# Mandatory daily Bronze tables -> may the partition be empty on Saturday / Sunday?
BRONZE_DAILY_TABLES = {
    "employees": False,
    "timesheets": False,
    "invoices": False,
    "expenses": False,
    "crm_events": False,
    "fx_rates": True,
}
GATED_LAYERS = {"silver": ("bronze", "silver"), "gold": ("gold",)}
EXPECTED_TABLES = {
    "silver": (
        "silver_clients",
        "silver_projects",
        "silver_survey_questions",
        "silver_fx_rates_daily",
        "silver_employees_scd2",
        "silver_invoices",
        "silver_expenses",
        "silver_timesheets",
        "silver_survey_responses",
        "silver_survey_answers",
        "silver_crm_events",
    ),
    "gold": (
        "gold_project_profitability",
        "gold_project_profitability_summary",
        "gold_department_finance",
        "gold_client_engagement",
        "gold_hr_enps_analytics",
        "gold_hr_survey_comments",
        "gold_employee_churn_features",
    ),
}


def bronze_gate(
    spark: SparkSession, batch_date: str, run_id: str | None, lakehouse_root: str | None
) -> int:
    """Non-empty mandatory daily Bronze partitions; persisted and enforced."""
    run_id = silver_io.resolve_run_id(run_id, batch_date)
    results = []
    for table, weekends_may_be_empty in BRONZE_DAILY_TABLES.items():
        path = silver_io.bronze_path(lakehouse_root, table)
        if not silver_io.delta_exists(spark, path):
            raise DQGateFailedError(f"bronze DQ gate failed: Bronze table {table} does not exist")
        results.append(
            check_non_empty_partition(
                silver_io.read_delta(spark, path),
                run_id=run_id,
                batch_date=batch_date,
                layer="bronze",
                table_name=table,
                allow_weekends_empty=weekends_may_be_empty,
            )
        )
    for result in results:
        print(f"[dq_gate] bronze {result.table_name:<12} {result.status} rows={result.total_count}")
    silver_io.persist_and_enforce_dq(spark, results, lakehouse_root)
    return len(results)


def audit_gate(
    spark: SparkSession,
    layer: str,
    batch_date: str,
    lakehouse_root: str | None,
    expected_tables: Sequence[str] | None = None,
) -> int:
    """Fail on hard FAIL results or missing tables in `dq_audit_results` for the batch date."""
    expected = EXPECTED_TABLES[layer] if expected_tables is None else expected_tables
    path = silver_io.audit_path(lakehouse_root)
    if not silver_io.delta_exists(spark, path):
        raise DQGateFailedError(f"{layer} DQ gate failed: dq_audit_results does not exist")
    rows = (
        silver_io.read_delta(spark, path)
        .where(F.col("batch_date") == F.lit(batch_date).cast("date"))
        .where(F.col("layer").isin(*GATED_LAYERS[layer]))
        .select("layer", "table_name", "check_name", "severity", "status", "failed_count")
        .collect()
    )
    for row in sorted(rows):
        if row.status != "PASS":
            print(
                f"[dq_gate] {row.status} {row.layer}.{row.table_name}::{row.check_name} "
                f"(severity={row.severity}, failed={row.failed_count})"
            )
    failures = [
        f"{row.table_name}.{row.check_name} ({row.failed_count})"
        for row in rows
        if row.status == "FAIL" and row.severity == "ERROR"
    ]
    missing = sorted(set(expected) - {row.table_name for row in rows})
    problems = failures + [f"{table}: no DQ results" for table in missing]
    if problems:
        raise DQGateFailedError(f"{layer} DQ gate failed for {batch_date}: " + ", ".join(problems))
    warnings = sum(row.status == "WARN" for row in rows)
    print(f"[dq_gate] {layer} gate passed: {len(rows)} checks, {warnings} WARN, 0 hard failures")
    return len(rows)


def run_gate(
    spark: SparkSession,
    layer: str,
    batch_date: str,
    run_id: str | None = None,
    lakehouse_root: str | None = None,
) -> int:
    if layer == "bronze":
        return bronze_gate(spark, batch_date, run_id, lakehouse_root)
    return audit_gate(spark, layer, batch_date, lakehouse_root)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run a layer DQ gate for one batch date.")
    parser.add_argument("--layer", required=True, choices=["bronze", "silver", "gold"])
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session(f"dq-gate-{args.layer}")
    try:
        run_gate(spark, args.layer, args.batch_date, args.run_id, args.lakehouse_root)
    finally:
        spark.stop()
