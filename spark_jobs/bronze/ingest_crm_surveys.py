"""Bronze ingestion for `crm_events` and `employee_surveys` (JSONL, raw nested JSON preserved)."""

from __future__ import annotations

import argparse

from pyspark.sql import SparkSession
from pyspark.sql.types import LongType, StringType, StructField, StructType

from spark_jobs.common.bronze_io import (
    JSONL_OPTIONS,
    ingest_daily_partition,
    with_corrupt_record,
)
from spark_jobs.common.spark_session import get_spark_session

# `payload` declared as STRING -> Spark keeps the polymorphic nested object as raw JSON text.
CRM_EVENTS_RAW_SCHEMA = with_corrupt_record(
    StructType(
        [
            StructField("event_id", StringType(), True),
            StructField("client_id", StringType(), True),
            StructField("event_type", StringType(), True),
            StructField("timestamp", StringType(), True),
            StructField("payload", StringType(), True),
        ]
    )
)

# `answers` declared as STRING -> raw JSON array (10 answers) is exploded later in Silver.
EMPLOYEE_SURVEYS_RAW_SCHEMA = with_corrupt_record(
    StructType(
        [
            StructField("survey_id", StringType(), True),
            StructField("emp_id", StringType(), True),
            StructField("submitted_at", StringType(), True),
            StructField("enps_score", LongType(), True),
            StructField("overall_comment", StringType(), True),
            StructField("answers", StringType(), True),
        ]
    )
)


def run(
    spark: SparkSession,
    batch_date: str,
    landing_root: str | None = None,
    lakehouse_root: str | None = None,
) -> dict[str, int]:
    """Ingest one daily batch; surveys only drop on pulse-wave days, so they are optional."""
    common = dict(batch_date=batch_date, landing_root=landing_root, lakehouse_root=lakehouse_root)
    return {
        "crm_events": ingest_daily_partition(
            spark,
            dataset="crm_events",
            extension="jsonl",
            fmt="json",
            schema=CRM_EVENTS_RAW_SCHEMA,
            options=JSONL_OPTIONS,
            **common,
        ),
        "employee_surveys": ingest_daily_partition(
            spark,
            dataset="employee_surveys",
            extension="jsonl",
            fmt="json",
            schema=EMPLOYEE_SURVEYS_RAW_SCHEMA,
            options=JSONL_OPTIONS,
            required=False,
            **common,
        ),
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Ingest CRM & Survey datasets into Bronze Delta.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--landing-root", default=None, help="Override Landing Zone path.")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("bronze-ingest-crm-surveys")
    try:
        print(run(spark, args.batch_date, args.landing_root, args.lakehouse_root))
    finally:
        spark.stop()
