"""Silver SCD Type 2 for `silver_employees_scd2` (from daily `bronze/employees` snapshots).

Design (documented in docs/architecture.md, section 3):
- Full rebuild from ALL Bronze snapshots <= batch_date on every run -> idempotent and
  independent of run order (backfills / re-runs give identical history).
- One row per (emp_id, snapshot_date) after cleansing; invalid rows of the current batch go
  to `silver_quarantine/employees` and are skipped in the history (previous version continues).
- A new version starts whenever the hash of TRACKED_COLUMNS differs from the previous valid
  snapshot of the same employee (A -> B -> A produces 3 versions).
- Closed intervals [valid_from, valid_to]; the current version has valid_to = 9999-12-31.
- Point-in-time join: ts.emp_id = e.emp_id AND ts.work_date BETWEEN e.valid_from AND e.valid_to
"""

from __future__ import annotations

import argparse
from datetime import date

from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from dq.checks import (
    check_no_rows_matching,
    check_non_empty_partition,
    check_quarantine_ratio,
    check_scd2_no_overlaps,
    check_unique_key,
)
from spark_jobs.common import silver_io
from spark_jobs.common.spark_session import get_spark_session

SILVER_TABLE = "silver_employees_scd2"
QUARANTINE_TABLE = "employees"

VALID_DEPARTMENTS = ("Engineering", "Data", "Consulting", "Sales", "Finance", "Operations")
VALID_SENIORITY = ("Junior", "Mid", "Senior", "Lead", "Principal")
VALID_WORK_MODES = ("Remote", "Hybrid", "Onsite")
VALID_CHURN_TYPES = ("voluntary", "involuntary")

RAW_COLUMNS = [
    "emp_id",
    "full_name",
    "department",
    "role",
    "seniority_level",
    "hourly_rate_eur",
    "hire_date",
    "last_promotion_date",
    "work_mode",
    "distance_km",
    "manager_id",
    "is_active",
    "termination_date",
    "churn_type",
    "snapshot_date",
]

# Assignment-required attributes + seniority_level (point-in-time peer group for compa_ratio).
TRACKED_COLUMNS = [
    "department",
    "role",
    "seniority_level",
    "hourly_rate_eur",
    "is_active",
    "termination_date",
    "churn_type",
]

OUTPUT_COLUMNS = [
    "emp_id",
    "version_number",
    "valid_from",
    "valid_to",
    "is_current",
    "full_name",
    "department",
    "role",
    "seniority_level",
    "hourly_rate_eur",
    "hire_date",
    "last_promotion_date",
    "work_mode",
    "distance_km",
    "manager_id",
    "is_active",
    "termination_date",
    "churn_type",
    "_tracked_hash",
    "_source_file",
    "_silver_updated_at",
]


def _raw(name: str) -> str:
    return f"{name}_raw"


def _to_bool(raw_name: str) -> Column:
    value = F.lower(silver_io.clean_str(raw_name))
    return F.when(value.isin("true", "1", "yes"), F.lit(True)).when(
        value.isin("false", "0", "no"), F.lit(False)
    )


def _unparseable_date(name: str) -> Column:
    """Raw value present but not a valid YYYY-MM-DD / DD.MM.YYYY date."""
    return silver_io.clean_str(_raw(name)).isNotNull() & F.col(name).isNull()


def evaluate_snapshots(bronze: DataFrame) -> DataFrame:
    """Type raw Bronze employee snapshots (raw values kept as *_raw) and attach dq_reasons."""
    meta = [c for c in bronze.columns if c.startswith("_")]
    raw = bronze.select(*[F.col(c).alias(_raw(c)) for c in RAW_COLUMNS], *meta)

    typed = raw.select(
        "*",
        F.upper(silver_io.clean_str(_raw("emp_id"))).alias("emp_id"),
        silver_io.clean_str(_raw("full_name")).alias("full_name"),
        silver_io.clean_str(_raw("department")).alias("department"),
        silver_io.clean_str(_raw("role")).alias("role"),
        silver_io.clean_str(_raw("seniority_level")).alias("seniority_level"),
        silver_io.clean_str(_raw("hourly_rate_eur")).cast("double").alias("hourly_rate_eur"),
        silver_io.parse_multi_format_date(_raw("hire_date")).alias("hire_date"),
        silver_io.parse_multi_format_date(_raw("last_promotion_date")).alias("last_promotion_date"),
        silver_io.clean_str(_raw("work_mode")).alias("work_mode"),
        silver_io.clean_str(_raw("distance_km")).cast("double").alias("distance_km"),
        F.upper(silver_io.clean_str(_raw("manager_id"))).alias("manager_id"),
        _to_bool(_raw("is_active")).alias("is_active"),
        silver_io.parse_multi_format_date(_raw("termination_date")).alias("termination_date"),
        F.lower(silver_io.clean_str(_raw("churn_type"))).alias("churn_type"),
        silver_io.parse_multi_format_date(_raw("snapshot_date")).alias("snapshot_date"),
    )

    return silver_io.with_dq_reasons(
        typed,
        [
            (F.col("emp_id").isNull(), "missing_emp_id"),
            (F.col("snapshot_date").isNull(), "invalid_snapshot_date"),
            (F.col("snapshot_date") != F.col("_batch_date"), "snapshot_date_mismatch"),
            (
                F.col("department").isNull() | ~F.col("department").isin(*VALID_DEPARTMENTS),
                "invalid_department",
            ),
            (F.col("role").isNull(), "missing_role"),
            (
                F.col("seniority_level").isNull()
                | ~F.col("seniority_level").isin(*VALID_SENIORITY),
                "invalid_seniority_level",
            ),
            (
                F.col("hourly_rate_eur").isNull() | (F.col("hourly_rate_eur") <= 0),
                "invalid_hourly_rate",
            ),
            (F.col("is_active").isNull(), "invalid_is_active"),
            (
                F.col("work_mode").isNull() | ~F.col("work_mode").isin(*VALID_WORK_MODES),
                "invalid_work_mode",
            ),
            (
                F.col("churn_type").isNotNull() & ~F.col("churn_type").isin(*VALID_CHURN_TYPES),
                "invalid_churn_type",
            ),
            (F.col("hire_date").isNull(), "invalid_hire_date"),
            (_unparseable_date("last_promotion_date"), "invalid_last_promotion_date"),
            (_unparseable_date("termination_date"), "invalid_termination_date"),
        ],
    )


def build_scd2(valid_snapshots: DataFrame) -> DataFrame:
    """Collapse valid daily snapshots into SCD2 versions with closed validity intervals."""
    snapshots = silver_io.deduplicate(
        valid_snapshots,
        ["emp_id", "snapshot_date"],
        [F.col("_batch_date").desc(), F.col("_source_file")],
    ).drop(*[_raw(c) for c in RAW_COLUMNS])

    tracked_hash = F.sha2(
        F.concat_ws(
            "||", *[F.coalesce(F.col(c).cast("string"), F.lit("<null>")) for c in TRACKED_COLUMNS]
        ),
        256,
    )
    by_emp = Window.partitionBy("emp_id").orderBy("snapshot_date")

    changes = (
        snapshots.withColumn("_tracked_hash", tracked_hash)
        .withColumn("_prev_hash", F.lag("_tracked_hash").over(by_emp))
        .where(F.col("_prev_hash").isNull() | (F.col("_prev_hash") != F.col("_tracked_hash")))
    )
    return (
        changes.withColumn("valid_from", F.col("snapshot_date"))
        .withColumn("_next_from", F.lead("snapshot_date").over(by_emp))
        .withColumn(
            "valid_to",
            F.coalesce(F.date_sub(F.col("_next_from"), 1), F.lit(silver_io.OPEN_END_DATE)),
        )
        .withColumn("is_current", F.col("_next_from").isNull())
        .withColumn("version_number", F.row_number().over(by_emp))
        .withColumn("_silver_updated_at", F.current_timestamp())
        .select(*OUTPUT_COLUMNS)
    )


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> dict[str, int]:
    """Rebuild `silver/silver_employees_scd2` and quarantine invalid rows of the current batch."""
    date.fromisoformat(batch_date)
    run_id = silver_io.resolve_run_id(run_id, batch_date)
    batch_lit = F.lit(batch_date).cast("date")

    bronze_emp_path = silver_io.bronze_path(lakehouse_root, "employees")
    if not silver_io.delta_exists(spark, bronze_emp_path):
        raise FileNotFoundError(f"Bronze table not found: {bronze_emp_path}")
    # All available Bronze snapshots: re-running an older batch_date keeps the full history.
    bronze = silver_io.read_delta(spark, bronze_emp_path)
    evaluated = evaluate_snapshots(bronze)
    valid_all, _ = silver_io.split_valid_quarantine(evaluated)
    valid_batch, quarantine_batch = silver_io.split_valid_quarantine(
        evaluated.where(F.col("_batch_date") == batch_lit)
    )

    silver_path = silver_io.silver_path(lakehouse_root, SILVER_TABLE)
    silver_io.write_full_table(build_scd2(valid_all), silver_path)
    silver_io.write_batch_partition(
        quarantine_batch, silver_io.quarantine_path(lakehouse_root, QUARANTINE_TABLE), batch_date
    )

    silver = silver_io.read_delta(spark, silver_path)
    current = silver.where("is_current")
    current_per_emp = silver.groupBy("emp_id").agg(
        F.sum(F.col("is_current").cast("int")).alias("current_versions")
    )
    n_quarantined = quarantine_batch.count()

    dq = {"run_id": run_id, "batch_date": batch_date}
    silver_kw = {**dq, "layer": "silver", "table_name": SILVER_TABLE}
    results = [
        check_non_empty_partition(bronze, layer="bronze", table_name="employees", **dq),
        check_unique_key(silver, ["emp_id", "valid_from"], **silver_kw),
        check_scd2_no_overlaps(silver, **dq),
        check_no_rows_matching(
            current_per_emp, "current_versions <> 1", "one_current_version_per_emp", **silver_kw
        ),
        check_no_rows_matching(
            silver, "hourly_rate_eur IS NULL", "not_null_hourly_rate_eur", **silver_kw
        ),
        check_no_rows_matching(
            current,
            "NOT is_active AND termination_date IS NULL",
            "inactive_without_termination_date",
            severity="WARN",
            **silver_kw,
        ),
        check_no_rows_matching(
            current,
            "is_active AND termination_date IS NOT NULL",
            "active_with_termination_date",
            severity="WARN",
            **silver_kw,
        ),
        check_quarantine_ratio(valid_batch.count(), n_quarantined, table_name=SILVER_TABLE, **dq),
    ]
    silver_io.persist_and_enforce_dq(spark, results, lakehouse_root)

    return {
        SILVER_TABLE: silver.count(),
        "employees": current.count(),
        "quarantined": n_quarantined,
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build silver_employees_scd2 (SCD Type 2).")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("silver-transform-employees-scd2")
    try:
        print(run(spark, args.batch_date, args.lakehouse_root, args.run_id))
    finally:
        spark.stop()
