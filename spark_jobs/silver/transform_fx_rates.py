"""Silver FX calendar spine & LOCF forward-fill for `silver_fx_rates_daily`.

Design:
- Rebuilt in full on every run from ALL Bronze FX rows up to `batch_date` (tiny table,
  ~6 pairs x 270 days), so re-runs and backfills in any order give identical output.
- Calendar spine = every day from the first valid rate date to `batch_date` x 6 pairs.
- Weekend/holiday gaps are forward-filled (LOCF) with `last(rate, ignorenulls=True)`.
- Invalid Bronze FX rows of the current batch are routed to `silver_quarantine/fx_rates`.
"""

from __future__ import annotations

import argparse
from datetime import date
from itertools import permutations

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from dq.checks import (
    check_no_rows_matching,
    check_non_empty_partition,
    check_quarantine_ratio,
    check_unique_key,
)
from spark_jobs.common import silver_io
from spark_jobs.common.spark_session import get_spark_session

SILVER_TABLE = silver_io.FX_TABLE  # "silver_fx_rates_daily"
QUARANTINE_TABLE = "fx_rates"
CURRENCIES = ("EUR", "USD", "CZK")
CURRENCY_PAIRS = list(permutations(CURRENCIES, 2))  # 6 ordered pairs
PAIR_KEY = ["rate_date", "currency_from", "currency_to"]
# Daily Bronze tables that define "the latest loaded day" (FX itself has no weekend batches).
CALENDAR_TABLES = ("fx_rates", "employees", "invoices", "timesheets")


def latest_bronze_batch(spark: SparkSession, lakehouse_root: str | None) -> date | None:
    """Latest loaded batch across daily Bronze tables (spine also covers trailing weekends)."""
    latest = []
    for table in CALENDAR_TABLES:
        path = silver_io.bronze_path(lakehouse_root, table)
        if silver_io.delta_exists(spark, path):
            latest.append(silver_io.read_delta(spark, path).agg(F.max("_batch_date")).first()[0])
    return max((d for d in latest if d is not None), default=None)


def evaluate_bronze_rates(bronze: DataFrame) -> DataFrame:
    """Type raw Bronze FX rows and attach `dq_reasons`."""
    typed = (
        bronze.withColumnRenamed("rate_date", "rate_date_raw")
        .withColumn("rate_date", silver_io.parse_multi_format_date("rate_date_raw"))
        .withColumn("currency_from", F.upper(silver_io.clean_str("currency_from")))
        .withColumn("currency_to", F.upper(silver_io.clean_str("currency_to")))
    )
    return silver_io.with_dq_reasons(
        typed,
        [
            (F.col("rate_date").isNull(), "invalid_rate_date"),
            (
                F.col("currency_from").isNull() | ~F.col("currency_from").isin(*CURRENCIES),
                "invalid_currency_from",
            ),
            (
                F.col("currency_to").isNull() | ~F.col("currency_to").isin(*CURRENCIES),
                "invalid_currency_to",
            ),
            (F.col("currency_from") == F.col("currency_to"), "same_currency_pair"),
            (F.col("rate").isNull() | (F.col("rate") <= 0), "invalid_rate"),
        ],
    )


def build_daily_rates(spark: SparkSession, valid_rates: DataFrame, end_date: str) -> DataFrame:
    """Calendar spine x 6 pairs, left-joined to observed rates and forward-filled (LOCF)."""
    # One observed rate per (date, pair); deterministic if a file was ever delivered twice.
    observed = silver_io.deduplicate(
        valid_rates,
        PAIR_KEY,
        [F.col("_batch_date").desc(), F.col("rate").asc()],
    ).select(*PAIR_KEY, "rate", F.col("rate_date").alias("source_rate_date"))

    start: date | None = observed.agg(F.min("rate_date")).first()[0]
    if start is None:
        raise ValueError(f"No valid FX rates available up to {end_date}.")

    days = spark.sql(
        f"SELECT explode(sequence(DATE'{start.isoformat()}', DATE'{end_date}', "
        "INTERVAL 1 DAY)) AS rate_date"
    )
    pairs = spark.createDataFrame(CURRENCY_PAIRS, "currency_from string, currency_to string")
    spine = days.crossJoin(pairs)

    locf = (
        Window.partitionBy("currency_from", "currency_to")
        .orderBy("rate_date")
        .rowsBetween(Window.unboundedPreceding, Window.currentRow)
    )
    return (
        spine.join(observed, PAIR_KEY, "left")
        .withColumn("rate", F.last("rate", ignorenulls=True).over(locf))
        .withColumn("source_rate_date", F.last("source_rate_date", ignorenulls=True).over(locf))
        .withColumn(
            "is_forward_filled",
            F.coalesce(F.col("source_rate_date") != F.col("rate_date"), F.lit(True)),
        )
        .withColumn("_silver_updated_at", F.current_timestamp())
        .select(*PAIR_KEY, "rate", "source_rate_date", "is_forward_filled", "_silver_updated_at")
    )


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> dict[str, int]:
    """Build `silver/silver_fx_rates_daily` (full rebuild) and quarantine the current batch."""
    date.fromisoformat(batch_date)
    run_id = silver_io.resolve_run_id(run_id, batch_date)
    batch_lit = F.lit(batch_date).cast("date")

    bronze_fx_path = silver_io.bronze_path(lakehouse_root, "fx_rates")
    if not silver_io.delta_exists(spark, bronze_fx_path):
        raise FileNotFoundError(f"Bronze table not found: {bronze_fx_path}")
    # All available Bronze history: re-running an older batch_date must never truncate the spine.
    bronze = silver_io.read_delta(spark, bronze_fx_path)
    latest_batch = latest_bronze_batch(spark, lakehouse_root)
    end_date = max(date.fromisoformat(batch_date), latest_batch or date.min).isoformat()

    evaluated = evaluate_bronze_rates(bronze)
    valid_all, _ = silver_io.split_valid_quarantine(evaluated)
    valid_batch, quarantine_batch = silver_io.split_valid_quarantine(
        evaluated.where(F.col("_batch_date") == batch_lit)
    )

    silver_path = silver_io.silver_path(lakehouse_root, SILVER_TABLE)
    daily = build_daily_rates(
        spark, valid_all.where(F.col("rate_date") <= F.lit(end_date).cast("date")), end_date
    )
    silver_io.write_full_table(daily, silver_path)
    silver_io.write_batch_partition(
        quarantine_batch, silver_io.quarantine_path(lakehouse_root, QUARANTINE_TABLE), batch_date
    )

    silver_df = silver_io.read_delta(spark, silver_path)
    valid_count, quarantined_count = valid_batch.count(), quarantine_batch.count()
    dq = {"run_id": run_id, "batch_date": batch_date}
    results = [
        check_non_empty_partition(
            bronze, layer="bronze", table_name="fx_rates", allow_weekends_empty=True, **dq
        ),
        check_no_rows_matching(
            silver_df,
            "rate IS NULL",
            "not_null_rate",
            layer="silver",
            table_name=SILVER_TABLE,
            **dq,
        ),
        check_unique_key(silver_df, PAIR_KEY, layer="silver", table_name=SILVER_TABLE, **dq),
        check_quarantine_ratio(valid_count, quarantined_count, table_name=SILVER_TABLE, **dq),
    ]
    silver_io.persist_and_enforce_dq(spark, results, lakehouse_root)

    return {SILVER_TABLE: silver_df.count(), "quarantined": quarantined_count}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build silver_fx_rates_daily.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("silver-transform-fx-rates")
    try:
        print(run(spark, args.batch_date, args.lakehouse_root, args.run_id))
    finally:
        spark.stop()
