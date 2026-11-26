"""Bronze ingestion for HR domain: `employees` (daily CSV snapshot) and `timesheets` (Parquet)."""

from __future__ import annotations

import argparse

from pyspark.sql import SparkSession
from pyspark.sql.types import DateType, DoubleType, StringType, StructField, StructType

from spark_jobs.common.bronze_io import (
    CSV_OPTIONS,
    ingest_daily_partition,
    string_schema,
    with_corrupt_record,
)
from spark_jobs.common.spark_session import get_spark_session

EMPLOYEES_RAW_SCHEMA = with_corrupt_record(
    string_schema(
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
    )
)

# Parquet is already typed at the source; pinning the schema keeps Bronze stable across days.
TIMESHEETS_RAW_SCHEMA = StructType(
    [
        StructField("ts_id", StringType(), True),
        StructField("emp_id", StringType(), True),
        StructField("project_id", StringType(), True),
        StructField("work_date", DateType(), True),
        StructField("hours", DoubleType(), True),
    ]
)


def run(
    spark: SparkSession,
    batch_date: str,
    landing_root: str | None = None,
    lakehouse_root: str | None = None,
) -> dict[str, int]:
    """Ingest one daily batch of `employees` and `timesheets` into Bronze Delta."""
    common = dict(batch_date=batch_date, landing_root=landing_root, lakehouse_root=lakehouse_root)
    return {
        "employees": ingest_daily_partition(
            spark,
            dataset="employees",
            extension="csv",
            fmt="csv",
            schema=EMPLOYEES_RAW_SCHEMA,
            options=CSV_OPTIONS,
            **common,
        ),
        "timesheets": ingest_daily_partition(
            spark,
            dataset="timesheets",
            extension="parquet",
            fmt="parquet",
            schema=TIMESHEETS_RAW_SCHEMA,
            options=None,
            **common,
        ),
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Ingest HR datasets into Bronze Delta.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--landing-root", default=None, help="Override Landing Zone path.")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("bronze-ingest-hr")
    try:
        print(run(spark, args.batch_date, args.landing_root, args.lakehouse_root))
    finally:
        spark.stop()
