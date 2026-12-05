"""Backfill the whole Silver layer for a date range in ONE SparkSession.

1. Dimensions - rebuilt from all available Bronze history, so they are order-independent:
   clients, reference (projects & survey_questions), FX daily spine, employees SCD2.
   Built once for --end-date, or for every day with --dimensions-daily (slower, but also writes
   their per-day quarantine partitions and Bronze DQ checks).
2. Daily facts, day by day: invoices & expenses, timesheets, surveys, CRM events.

A failed hard DQ gate raises immediately and the log line before it names the day and job.
"""

from __future__ import annotations

import argparse
import time
from collections.abc import Callable, Iterator
from datetime import date, timedelta

from pyspark.sql import SparkSession

from spark_jobs.common import silver_io
from spark_jobs.common.spark_session import get_spark_session
from spark_jobs.silver import (
    transform_crm_events,
    transform_employees_scd2,
    transform_fx_rates,
    transform_invoices_expenses,
    transform_reference,
    transform_surveys,
    transform_timesheets,
)
from spark_jobs.silver.transform_clients import transform_clients

Job = Callable[[SparkSession, str, "str | None", str], object]


def _clients(spark: SparkSession, day: str, lakehouse_root: str | None, run_id: str) -> dict:
    valid, quarantine = transform_clients(spark, day, lakehouse_root, run_id)
    return {"silver_clients": valid.count(), "quarantined_clients": quarantine.count()}


DIMENSION_JOBS: tuple[tuple[str, Job], ...] = (
    ("clients", _clients),
    ("reference", transform_reference.run),
    ("fx_rates", transform_fx_rates.run),
    ("employees_scd2", transform_employees_scd2.run),
)
FACT_JOBS: tuple[tuple[str, Job], ...] = (
    ("invoices_expenses", transform_invoices_expenses.run),
    ("timesheets", transform_timesheets.run),
    ("surveys", transform_surveys.run),
    ("crm_events", transform_crm_events.run),
)


GLOBAL_KEYS = {
    "silver_invoices": ["inv_id"],
    "silver_expenses": ["exp_id"],
    "silver_timesheets": ["ts_id"],
    "silver_survey_responses": ["survey_id"],
    "silver_survey_answers": ["survey_id", "question_id"],
    "silver_crm_events": ["event_id"],
}


def verify_global_uniqueness(spark: SparkSession, lakehouse_root: str | None) -> None:
    """One full-table uniqueness check per backfill (daily jobs only check their own partition)."""
    for table, keys in GLOBAL_KEYS.items():
        path = silver_io.silver_path(lakehouse_root, table)
        if not silver_io.delta_exists(spark, path):
            continue
        df = silver_io.read_delta(spark, path)
        duplicates = df.groupBy(*keys).count().where("count > 1").count()
        print(
            f"[silver] global uniqueness {table:<24} rows={df.count():>8} "
            f"duplicate keys={duplicates}",
            flush=True,
        )
        if duplicates:
            raise RuntimeError(f"{table}: {duplicates} duplicate keys {keys} across batch dates")


def daterange(start: date, end: date) -> Iterator[date]:
    current = start
    while current <= end:
        yield current
        current += timedelta(days=1)


def _run_job(
    name: str, job: Job, spark: SparkSession, day: str, lakehouse_root: str | None, prefix: str
) -> None:
    started = time.perf_counter()
    print(f"[silver] {day} {name:<18} running ...", flush=True)
    result = job(spark, day, lakehouse_root, f"{prefix}-{day}")
    print(f"[silver] {day} {name:<18} {time.perf_counter() - started:6.1f} s  {result}", flush=True)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Backfill all Silver tables for a date range.")
    parser.add_argument("--start-date", required=True, help="First batch date (YYYY-MM-DD).")
    parser.add_argument("--end-date", required=True, help="Last batch date, inclusive.")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id-prefix", default="backfill", help="Prefix for DQ run ids.")
    parser.add_argument(
        "--dimensions-daily",
        action="store_true",
        help="Also run the dimension jobs for every day (per-day quarantine & Bronze DQ checks).",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    start, end = date.fromisoformat(args.start_date), date.fromisoformat(args.end_date)
    if start > end:
        raise ValueError("--start-date must be <= --end-date")

    spark = get_spark_session("silver-backfill-range")
    spark.sparkContext.setLogLevel("WARN")
    started = time.perf_counter()
    try:
        dimension_days = list(daterange(start, end)) if args.dimensions_daily else [end]
        for day in dimension_days:
            for name, job in DIMENSION_JOBS:
                _run_job(name, job, spark, day.isoformat(), args.lakehouse_root, args.run_id_prefix)
        for day in daterange(start, end):
            for name, job in FACT_JOBS:
                _run_job(name, job, spark, day.isoformat(), args.lakehouse_root, args.run_id_prefix)
            spark.catalog.clearCache()
        verify_global_uniqueness(spark, args.lakehouse_root)
    finally:
        print(f"[silver] backfill {start}..{end} finished in {time.perf_counter() - started:.0f} s")
        spark.stop()


if __name__ == "__main__":
    main()
