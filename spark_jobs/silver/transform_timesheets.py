"""Silver transformation & quarantine for `silver_timesheets`.

Per daily batch (`replaceWhere _batch_date`):
1. Validate rows into `dq_reasons`: missing ids, NULL project, unknown project
   (vs `silver_projects`), hours <= 0 / > 24, unknown employee (no SCD2 version valid on
   `work_date`) and post-termination "zombie" entries (the SCD2 version valid on `work_date`
   has `termination_date <= work_date`).
2. Resolve exact & near duplicates by `ts_id` deterministically: valid row first, then the
   LOWEST `hours`, then `project_id`, then `_source_file`. Superseded rows go to quarantine
   with `duplicate_ts_id` (zero silent data loss).
3. Valid rows -> `silver/silver_timesheets`; all others -> `silver_quarantine/timesheets`.
"""

from __future__ import annotations

import argparse
from datetime import date

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from dq.checks import (
    check_no_rows_matching,
    check_non_empty_partition,
    check_quarantine_ratio,
    check_rate_threshold,
    check_unique_key,
)
from spark_jobs.common import silver_io
from spark_jobs.common.spark_session import get_spark_session

SILVER_TABLE = "silver_timesheets"
QUARANTINE_TABLE = "timesheets"
DUPLICATE_REASON = "duplicate_ts_id"
MAX_DUPLICATE_RATE = 0.10


def _require(spark: SparkSession, path: str, hint: str) -> DataFrame:
    if not silver_io.delta_exists(spark, path):
        raise FileNotFoundError(f"{hint}: {path} missing")
    return silver_io.read_delta(spark, path)


def evaluate_timesheets(
    bronze: DataFrame, employees_scd2: DataFrame, projects: DataFrame
) -> DataFrame:
    """Attach dq_reasons (incl. point-in-time zombie check) and flag duplicate `ts_id` rows."""
    typed = (
        bronze.withColumn("ts_id", silver_io.clean_str("ts_id"))
        .withColumn("emp_id", F.upper(silver_io.clean_str("emp_id")))
        .withColumn("project_id", silver_io.clean_str("project_id"))
    )
    versions = employees_scd2.select(
        F.col("emp_id").alias("_emp_id"),
        F.col("valid_from").alias("_valid_from"),
        F.col("valid_to").alias("_valid_to"),
        F.col("termination_date").alias("_termination_date"),
    )
    with_emp = typed.join(
        versions,
        (F.col("emp_id") == F.col("_emp_id"))
        & F.col("work_date").between(F.col("_valid_from"), F.col("_valid_to")),
        "left",
    )
    known_projects = (
        projects.select("project_id").distinct().withColumn("_project_known", F.lit(True))
    )
    with_fk = with_emp.join(F.broadcast(known_projects), "project_id", "left")

    evaluated = silver_io.with_dq_reasons(
        with_fk,
        [
            (F.col("ts_id").isNull(), "missing_ts_id"),
            (F.col("emp_id").isNull(), "missing_emp_id"),
            (F.col("project_id").isNull(), "missing_project_id"),
            (
                F.col("project_id").isNotNull() & F.col("_project_known").isNull(),
                "unknown_project_id",
            ),
            (F.col("work_date").isNull(), "invalid_work_date"),
            (F.col("hours").isNull() | (F.col("hours") <= 0), "hours_non_positive"),
            (F.col("hours") > 24, "hours_over_24"),
            (
                F.col("emp_id").isNotNull()
                & F.col("work_date").isNotNull()
                & F.col("_emp_id").isNull(),
                "unknown_emp_id",
            ),
            (F.col("work_date") >= F.col("_termination_date"), "post_termination"),
        ],
    )
    return silver_io.flag_duplicates(
        evaluated,
        ["ts_id"],
        [
            F.col("hours").asc_nulls_last(),
            F.col("project_id").asc_nulls_last(),
            F.col("_source_file"),
        ],
        DUPLICATE_REASON,
    ).drop("_emp_id", "_valid_from", "_valid_to", "_termination_date", "_project_known")


def _count_reason(quarantine: DataFrame, reason: str) -> int:
    return quarantine.where(F.array_contains(F.col(silver_io.DQ_REASONS_COL), reason)).count()


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> dict[str, int]:
    """Build one daily batch of `silver_timesheets` and apply the DQ gate."""
    date.fromisoformat(batch_date)
    run_id = silver_io.resolve_run_id(run_id, batch_date)

    bronze = silver_io.read_bronze_batch(spark, "timesheets", batch_date, lakehouse_root)
    if bronze is None:
        raise FileNotFoundError("Bronze table not found: timesheets")
    scd2 = _require(
        spark,
        silver_io.silver_path(lakehouse_root, "silver_employees_scd2"),
        "Run transform_employees_scd2 first",
    )
    projects = _require(
        spark,
        silver_io.silver_path(lakehouse_root, "silver_projects"),
        "Run transform_reference first",
    )

    evaluated = evaluate_timesheets(bronze, scd2, projects).cache()
    valid, quarantine = silver_io.split_valid_quarantine(evaluated)
    silver_batch = (
        valid.withColumn("is_weekend", F.dayofweek("work_date").isin(1, 7))
        .withColumn("_silver_updated_at", F.current_timestamp())
        .select(
            "ts_id",
            "emp_id",
            "project_id",
            "work_date",
            "hours",
            "is_weekend",
            "_batch_date",
            "_ingested_at",
            "_source_file",
            "_silver_updated_at",
        )
    )
    silver_path = silver_io.silver_path(lakehouse_root, SILVER_TABLE)
    silver_io.write_batch_partition(silver_batch, silver_path, batch_date)
    silver_io.write_batch_partition(
        quarantine, silver_io.quarantine_path(lakehouse_root, QUARANTINE_TABLE), batch_date
    )

    silver_all = silver_io.read_delta(spark, silver_path)
    written = silver_all.where(F.col("_batch_date") == F.lit(batch_date).cast("date"))
    n_valid, n_quarantined, n_total = written.count(), quarantine.count(), bronze.count()
    n_duplicates = _count_reason(quarantine, DUPLICATE_REASON)
    n_zombies = _count_reason(quarantine, "post_termination")
    n_rule_failures = quarantine.where(
        F.size(F.array_remove(F.col(silver_io.DQ_REASONS_COL), DUPLICATE_REASON)) > 0
    ).count()

    dq = {"run_id": run_id, "batch_date": batch_date}
    kw = {**dq, "layer": "silver", "table_name": SILVER_TABLE}
    results = [
        check_non_empty_partition(bronze, layer="bronze", table_name="timesheets", **dq),
        check_unique_key(written, ["ts_id"], **kw),
        check_no_rows_matching(
            written,
            "emp_id IS NULL OR project_id IS NULL OR hours <= 0 OR hours > 24",
            "valid_keys_and_hours",
            **kw,
        ),
        check_rate_threshold(
            n_zombies, n_total, "zombie_timesheet_count", max_ratio=0.0, severity="WARN", **kw
        ),
        check_rate_threshold(
            n_duplicates, n_total, "duplicate_rate", max_ratio=MAX_DUPLICATE_RATE, **kw
        ),
        check_quarantine_ratio(n_valid, n_rule_failures, table_name=SILVER_TABLE, **dq),
    ]
    evaluated.unpersist()
    silver_io.persist_and_enforce_dq(spark, results, lakehouse_root)

    return {SILVER_TABLE: n_valid, "quarantined_timesheets": n_quarantined}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build silver_timesheets.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("silver-transform-timesheets")
    try:
        print(run(spark, args.batch_date, args.lakehouse_root, args.run_id))
    finally:
        spark.stop()
