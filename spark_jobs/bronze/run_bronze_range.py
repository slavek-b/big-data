"""Run all Bronze ingestion jobs for a date range in ONE SparkSession (fast local backfill)."""

from __future__ import annotations

import argparse
from collections.abc import Iterator
from datetime import date, timedelta

from spark_jobs.bronze import ingest_crm_surveys, ingest_finance, ingest_hr, ingest_reference
from spark_jobs.bronze.ingest_clients import ingest_clients
from spark_jobs.common.spark_session import get_spark_session

DAILY_JOBS = (ingest_hr.run, ingest_finance.run, ingest_crm_surveys.run)


def daterange(start: date, end: date) -> Iterator[date]:
    current = start
    while current <= end:
        yield current
        current += timedelta(days=1)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Backfill all Bronze tables for a date range.")
    parser.add_argument("--start-date", required=True, help="First batch date (YYYY-MM-DD).")
    parser.add_argument("--end-date", required=True, help="Last batch date, inclusive.")
    parser.add_argument("--landing-root", default=None, help="Override Landing Zone path.")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    start, end = date.fromisoformat(args.start_date), date.fromisoformat(args.end_date)
    if start > end:
        raise ValueError("--start-date must be <= --end-date")

    spark = get_spark_session("bronze-backfill-range")
    try:
        # Full-load snapshots only need one ingest, stamped with the last batch date.
        ingest_clients(
            spark,
            batch_date=end.isoformat(),
            landing_root=args.landing_root,
            lakehouse_root=args.lakehouse_root,
        )
        ingest_reference.run(spark, end.isoformat(), args.landing_root, args.lakehouse_root)

        for day in daterange(start, end):
            for job in DAILY_JOBS:
                job(spark, day.isoformat(), args.landing_root, args.lakehouse_root)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
