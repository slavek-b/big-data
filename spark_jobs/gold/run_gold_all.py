"""Build all Gold marts in ONE SparkSession, then run the Gold DQ gate.

Every mart is a full rebuild from all Silver data, so one run after a Silver backfill is enough
(Airflow runs the same jobs as parallel tasks, followed by `dq_gold_gate`).
"""

from __future__ import annotations

import argparse
import time

from spark_jobs.common.spark_session import get_spark_session
from spark_jobs.dq_gate import audit_gate
from spark_jobs.gold import (
    build_client_engagement,
    build_department_finance,
    build_employee_churn_features,
    build_hr_enps_analytics,
    build_hr_survey_comments,
    build_project_profitability,
)

GOLD_JOBS = (
    ("project_profitability", build_project_profitability.run),
    ("department_finance", build_department_finance.run),
    ("client_engagement", build_client_engagement.run),
    ("hr_enps_analytics", build_hr_enps_analytics.run),
    ("hr_survey_comments", build_hr_survey_comments.run),
    ("employee_churn_features", build_employee_churn_features.run),
)


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build all Gold marts for one batch date.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Run identifier for the DQ audit rows.")
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    run_id = args.run_id or f"gold-{args.batch_date}"
    spark = get_spark_session("gold-all")
    spark.sparkContext.setLogLevel("WARN")
    started = time.perf_counter()
    try:
        for name, job in GOLD_JOBS:
            job_started = time.perf_counter()
            result = job(spark, args.batch_date, args.lakehouse_root, run_id)
            print(f"[gold] {name:<24} {time.perf_counter() - job_started:6.1f} s  {result}")
        audit_gate(spark, "gold", args.batch_date, args.lakehouse_root)
    finally:
        print(f"[gold] all marts finished in {time.perf_counter() - started:.0f} s")
        spark.stop()


if __name__ == "__main__":
    main()
