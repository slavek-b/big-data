"""Gold mart `gold_department_finance`.

Grain: (department, category, year_month).
- Expenses: expense_count, total_expense_eur, avg_expense_eur and the category's share of the
  department's monthly spend (`expense_share_pct`), from valid `silver_expenses` (already in EUR).
- Department-level metrics, repeated on every category row of the same (department, year_month)
  (do NOT sum them across categories):
  - headcount: distinct active employees on any weekday of the month (SCD2 version valid that day),
  - avg_daily_headcount and capacity_hours = active employee-weekdays * 8 h,
  - billable_hours & labor_cost_eur: timesheets assigned to the department of the SCD2 version
    valid on `work_date` (point-in-time, so transfers are counted where the work happened),
  - billable_utilization_pct = billable_hours / capacity_hours * 100.
The calendar runs over the timesheet period (first to last `work_date`); weekends add no capacity
but weekend hours still count as billable.

Full rebuild from all Silver data, published with write-audit-publish (`gold_io`).
"""

from __future__ import annotations

import argparse

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from dq.checks import check_amount_reconciles, check_no_rows_matching
from spark_jobs.common import gold_io, silver_io
from spark_jobs.common.spark_session import get_spark_session

TABLE = "gold_department_finance"
GRAIN = ["department", "category", "year_month"]
HOURS_PER_DAY = 8.0
MAX_UTILIZATION_PCT = 150.0

SCHEMA = {
    "department": "string",
    "category": "string",
    "year_month": "string",
    "expense_count": "bigint",
    "total_expense_eur": "double",
    "avg_expense_eur": "double",
    "expense_share_pct": "double",
    "expense_per_head_eur": "double",
    "headcount": "bigint",
    "avg_daily_headcount": "double",
    "capacity_hours": "double",
    "billable_hours": "double",
    "labor_cost_eur": "double",
    "billable_utilization_pct": "double",
}


def monthly_expenses(expenses: DataFrame) -> DataFrame:
    department_month = Window.partitionBy("department", "year_month")
    return (
        expenses.groupBy(
            "department", "category", gold_io.year_month("expense_date").alias("year_month")
        )
        .agg(
            F.count("*").alias("expense_count"),
            F.sum("amount_eur").alias("total_expense_eur"),
        )
        .withColumn(
            "expense_share_pct",
            gold_io.safe_ratio_pct(
                F.col("total_expense_eur"), F.sum("total_expense_eur").over(department_month)
            ),
        )
    )


def active_employee_weekdays(
    spark: SparkSession, employees: DataFrame, start: str, end: str
) -> DataFrame:
    """One row per (emp_id, weekday) on which the employee's valid SCD2 version is active."""
    weekdays = spark.sql(
        f"SELECT explode(sequence(DATE'{start}', DATE'{end}', INTERVAL 1 DAY)) AS day"
    ).where(~F.dayofweek("day").isin(1, 7))
    versions = employees.where(F.col("is_active")).select(
        "emp_id", "department", "valid_from", "valid_to"
    )
    return weekdays.join(
        F.broadcast(versions), F.col("day").between(F.col("valid_from"), F.col("valid_to"))
    ).select("emp_id", "department", "day")


def monthly_staffing(active_days: DataFrame) -> DataFrame:
    return (
        active_days.groupBy("department", gold_io.year_month("day").alias("year_month"))
        .agg(
            F.countDistinct("emp_id").alias("headcount"),
            F.count("*").alias("employee_weekdays"),
            F.countDistinct("day").alias("weekdays"),
        )
        .withColumn(
            "avg_daily_headcount", F.round(F.col("employee_weekdays") / F.col("weekdays"), 2)
        )
        .withColumn("capacity_hours", F.col("employee_weekdays") * F.lit(HOURS_PER_DAY))
    )


def monthly_work(timesheets: DataFrame, employees: DataFrame) -> DataFrame:
    """Billable hours and labor cost per department of the SCD2 version valid on work_date."""
    versions = employees.select(
        F.col("emp_id").alias("_emp_id"),
        F.col("valid_from").alias("_valid_from"),
        F.col("valid_to").alias("_valid_to"),
        "department",
        "hourly_rate_eur",
    )
    on_version = (F.col("emp_id") == F.col("_emp_id")) & F.col("work_date").between(
        F.col("_valid_from"), F.col("_valid_to")
    )
    return (
        timesheets.join(F.broadcast(versions), on_version, "inner")
        .groupBy("department", gold_io.year_month("work_date").alias("year_month"))
        .agg(
            F.sum("hours").alias("billable_hours"),
            F.sum(F.col("hours") * F.col("hourly_rate_eur")).alias("labor_cost_eur"),
        )
    )


def build_mart(expenses: DataFrame, staffing: DataFrame, work: DataFrame) -> DataFrame:
    department_month = staffing.join(work, ["department", "year_month"], "full")
    return (
        expenses.join(department_month, ["department", "year_month"], "left")
        .withColumn(
            "avg_expense_eur", F.round(F.col("total_expense_eur") / F.col("expense_count"), 2)
        )
        .withColumn(
            "expense_per_head_eur",
            F.round(F.col("total_expense_eur") / F.col("headcount"), 2),
        )
        .withColumn(
            "billable_utilization_pct",
            gold_io.safe_ratio_pct(F.col("billable_hours"), F.col("capacity_hours")),
        )
        .withColumn("total_expense_eur", F.round("total_expense_eur", 2))
        .withColumn("billable_hours", F.round("billable_hours", 2))
        .withColumn("labor_cost_eur", F.round("labor_cost_eur", 2))
    )


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> dict[str, int]:
    """Build and publish `gold_department_finance`."""
    run_id = silver_io.resolve_run_id(run_id, batch_date)
    expenses = gold_io.read_silver(spark, "silver_expenses", lakehouse_root)
    timesheets = gold_io.read_silver(spark, "silver_timesheets", lakehouse_root)
    employees = gold_io.read_silver(spark, "silver_employees_scd2", lakehouse_root)

    start, end = timesheets.agg(F.min("work_date"), F.max("work_date")).first()
    staffing = monthly_staffing(
        active_employee_weekdays(spark, employees, start.isoformat(), end.isoformat())
    )
    mart = build_mart(
        monthly_expenses(expenses), staffing, monthly_work(timesheets, employees)
    ).cache()

    kw = {"run_id": run_id, "batch_date": batch_date, "layer": gold_io.LAYER, "table_name": TABLE}
    extra_checks = [
        check_amount_reconciles(
            expenses.agg(F.sum("amount_eur")).first()[0],
            mart.agg(F.sum("total_expense_eur")).first()[0],
            "total_expense_reconciles_with_silver",
            tolerance=0.01 * mart.count(),  # every row is rounded to cents
            **kw,
        ),
        check_no_rows_matching(
            mart, F.col("headcount").isNull(), "department_without_headcount", severity="WARN", **kw
        ),
        check_no_rows_matching(
            mart,
            F.col("billable_utilization_pct") > MAX_UTILIZATION_PCT,
            f"billable_utilization_above_{int(MAX_UTILIZATION_PCT)}pct",
            severity="WARN",
            **kw,
        ),
    ]
    rows = gold_io.publish_gold_table(
        spark,
        mart,
        table=TABLE,
        grain=GRAIN,
        schema=SCHEMA,
        batch_date=batch_date,
        run_id=run_id,
        lakehouse_root=lakehouse_root,
        extra_checks=extra_checks,
    )
    mart.unpersist()
    return {TABLE: rows}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build gold_department_finance.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("gold-department-finance")
    try:
        print(run(spark, args.batch_date, args.lakehouse_root, args.run_id))
    finally:
        spark.stop()
