"""Bronze ingestion for Finance domain: `fx_rates` (weekdays only), `invoices`, `expenses`."""

from __future__ import annotations

import argparse

from pyspark.sql import SparkSession
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

from spark_jobs.common.bronze_io import (
    CSV_OPTIONS,
    JSON_ARRAY_OPTIONS,
    JSONL_OPTIONS,
    ingest_daily_partition,
    string_schema,
    validate_batch_date,
    with_corrupt_record,
)
from spark_jobs.common.spark_session import get_spark_session

FX_RATES_RAW_SCHEMA = with_corrupt_record(
    StructType(
        [
            StructField("rate_date", StringType(), True),
            StructField("currency_from", StringType(), True),
            StructField("currency_to", StringType(), True),
            StructField("rate", DoubleType(), True),
        ]
    )
)

# `issued_at` / `paid_at` stay raw strings (mix of YYYY-MM-DD and DD.MM.YYYY) - parsed in Silver.
INVOICES_RAW_SCHEMA = with_corrupt_record(
    StructType(
        [
            StructField("inv_id", StringType(), True),
            StructField("client_id", StringType(), True),
            StructField("project_id", StringType(), True),
            StructField("amount", DoubleType(), True),
            StructField("currency", StringType(), True),
            StructField("issued_at", StringType(), True),
            StructField("paid_at", StringType(), True),
        ]
    )
)

EXPENSES_RAW_SCHEMA = with_corrupt_record(
    string_schema("exp_id", "department", "category", "amount", "currency", "expense_date")
)


def run(
    spark: SparkSession,
    batch_date: str,
    landing_root: str | None = None,
    lakehouse_root: str | None = None,
) -> dict[str, int]:
    """Ingest one daily Finance batch; a missing weekend `fx_rates` file is skipped, not failed."""
    common = dict(batch_date=batch_date, landing_root=landing_root, lakehouse_root=lakehouse_root)

    fx_count = ingest_daily_partition(
        spark,
        dataset="fx_rates",
        extension="json",
        fmt="json",
        schema=FX_RATES_RAW_SCHEMA,
        options=JSON_ARRAY_OPTIONS,
        required=False,
        **common,
    )
    if fx_count == 0 and validate_batch_date(batch_date).weekday() < 5:
        print(f"[bronze] WARNING: fx_rates missing on weekday {batch_date} (DQ gate will flag it)")

    return {
        "fx_rates": fx_count,
        "invoices": ingest_daily_partition(
            spark,
            dataset="invoices",
            extension="jsonl",
            fmt="json",
            schema=INVOICES_RAW_SCHEMA,
            options=JSONL_OPTIONS,
            **common,
        ),
        "expenses": ingest_daily_partition(
            spark,
            dataset="expenses",
            extension="csv",
            fmt="csv",
            schema=EXPENSES_RAW_SCHEMA,
            options=CSV_OPTIONS,
            **common,
        ),
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Ingest Finance datasets into Bronze Delta.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--landing-root", default=None, help="Override Landing Zone path.")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("bronze-ingest-finance")
    try:
        print(run(spark, args.batch_date, args.landing_root, args.lakehouse_root))
    finally:
        spark.stop()
