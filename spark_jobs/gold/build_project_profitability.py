"""Gold marts `gold_project_profitability` and `gold_project_profitability_summary`.

Grain: (project_id, year_month) - month of `issued_date` for revenue, of `work_date` for labor.
- invoiced_revenue_eur / credit_notes_eur (negative) / net_revenue_eur from valid `silver_invoices`
  (orphans are already quarantined, amounts already converted to EUR on the daily FX spine).
- labor_cost_eur = SUM(hours * hourly_rate_eur) using the SCD2 version valid on `work_date`
  (closed intervals: work_date BETWEEN valid_from AND valid_to).
- gross_margin_eur = net_revenue_eur - labor_cost_eur; gross_margin_pct NULL if net revenue = 0.
- budget_utilization_pct = labor_cost_eur / budget_eur * 100 (month) + cumulative budget burn.
Summary: one row per project over the whole history.

Full rebuild from all Silver data, published with write-audit-publish (`gold_io`).
"""

from __future__ import annotations

import argparse

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from dq.checks import check_amount_reconciles, check_no_rows_matching
from spark_jobs.common import gold_io, silver_io
from spark_jobs.common.spark_session import get_spark_session

TABLE = "gold_project_profitability"
SUMMARY_TABLE = "gold_project_profitability_summary"
GRAIN = ["project_id", "year_month"]

SCHEMA = {
    "project_id": "string",
    "year_month": "string",
    "client_id": "string",
    "project_status": "string",
    "budget_eur": "double",
    "invoice_count": "bigint",
    "credit_note_count": "bigint",
    "invoiced_revenue_eur": "double",
    "credit_notes_eur": "double",
    "net_revenue_eur": "double",
    "timesheet_count": "bigint",
    "employee_count": "bigint",
    "billable_hours": "double",
    "labor_cost_eur": "double",
    "gross_margin_eur": "double",
    "gross_margin_pct": "double",
    "budget_utilization_pct": "double",
    "cumulative_labor_cost_eur": "double",
    "cumulative_budget_utilization_pct": "double",
}
SUMMARY_SCHEMA = {
    "project_id": "string",
    "client_id": "string",
    "project_status": "string",
    "budget_eur": "double",
    "first_month": "string",
    "last_month": "string",
    "active_months": "bigint",
    "invoice_count": "bigint",
    "credit_note_count": "bigint",
    "invoiced_revenue_eur": "double",
    "credit_notes_eur": "double",
    "net_revenue_eur": "double",
    "billable_hours": "double",
    "labor_cost_eur": "double",
    "gross_margin_eur": "double",
    "gross_margin_pct": "double",
    "budget_utilization_pct": "double",
}
COUNT_COLS = ["invoice_count", "credit_note_count", "timesheet_count", "employee_count"]
AMOUNT_COLS = ["invoiced_revenue_eur", "credit_notes_eur", "billable_hours", "labor_cost_eur"]
MONEY_COLS = [
    "invoiced_revenue_eur",
    "credit_notes_eur",
    "net_revenue_eur",
    "billable_hours",
    "labor_cost_eur",
    "gross_margin_eur",
    "cumulative_labor_cost_eur",
]


def monthly_revenue(invoices: DataFrame) -> DataFrame:
    credit = F.col("is_credit_note")
    return invoices.groupBy(
        "project_id", gold_io.year_month("issued_date").alias("year_month")
    ).agg(
        F.count(F.when(~credit, True)).alias("invoice_count"),
        F.count(F.when(credit, True)).alias("credit_note_count"),
        F.sum(F.when(~credit, F.col("amount_eur")).otherwise(0.0)).alias("invoiced_revenue_eur"),
        F.sum(F.when(credit, F.col("amount_eur")).otherwise(0.0)).alias("credit_notes_eur"),
    )


def costed_timesheets(timesheets: DataFrame, employees: DataFrame) -> DataFrame:
    """Attach the hourly rate valid on `work_date` (point-in-time SCD2 join, broadcast dim)."""
    versions = employees.select(
        F.col("emp_id").alias("_emp_id"),
        F.col("valid_from").alias("_valid_from"),
        F.col("valid_to").alias("_valid_to"),
        "hourly_rate_eur",
    )
    on_version = (F.col("emp_id") == F.col("_emp_id")) & F.col("work_date").between(
        F.col("_valid_from"), F.col("_valid_to")
    )
    return (
        timesheets.join(F.broadcast(versions), on_version, "left")
        .drop("_emp_id", "_valid_from", "_valid_to")
        .withColumn("labor_cost_eur", F.col("hours") * F.col("hourly_rate_eur"))
    )


def monthly_labor(costed: DataFrame) -> DataFrame:
    return costed.groupBy("project_id", gold_io.year_month("work_date").alias("year_month")).agg(
        F.count("*").alias("timesheet_count"),
        F.countDistinct("emp_id").alias("employee_count"),
        F.sum("hours").alias("billable_hours"),
        F.sum("labor_cost_eur").alias("labor_cost_eur"),
    )


def build_monthly(revenue: DataFrame, labor: DataFrame, projects: DataFrame) -> DataFrame:
    burn = (
        Window.partitionBy("project_id")
        .orderBy("year_month")
        .rowsBetween(Window.unboundedPreceding, Window.currentRow)
    )
    df = (
        revenue.join(labor, GRAIN, "full")
        .na.fill(0, subset=COUNT_COLS + AMOUNT_COLS)
        .join(F.broadcast(projects), "project_id", "left")
        .withColumn("net_revenue_eur", F.col("invoiced_revenue_eur") + F.col("credit_notes_eur"))
        .withColumn("gross_margin_eur", F.col("net_revenue_eur") - F.col("labor_cost_eur"))
        .withColumn(
            "gross_margin_pct",
            gold_io.safe_ratio_pct(F.col("gross_margin_eur"), F.col("net_revenue_eur")),
        )
        .withColumn(
            "budget_utilization_pct",
            gold_io.safe_ratio_pct(F.col("labor_cost_eur"), F.col("budget_eur")),
        )
        .withColumn("cumulative_labor_cost_eur", F.sum("labor_cost_eur").over(burn))
        .withColumn(
            "cumulative_budget_utilization_pct",
            gold_io.safe_ratio_pct(F.col("cumulative_labor_cost_eur"), F.col("budget_eur")),
        )
    )
    for column in MONEY_COLS:
        df = df.withColumn(column, F.round(column, 2))
    return df


def build_summary(monthly: DataFrame) -> DataFrame:
    summed = ["invoice_count", "credit_note_count", *AMOUNT_COLS, "net_revenue_eur"]
    return (
        monthly.groupBy("project_id", "client_id", "project_status", "budget_eur")
        .agg(
            F.min("year_month").alias("first_month"),
            F.max("year_month").alias("last_month"),
            F.count("*").alias("active_months"),
            *[F.sum(column).alias(column) for column in summed],
        )
        .withColumn("gross_margin_eur", F.col("net_revenue_eur") - F.col("labor_cost_eur"))
        .withColumn(
            "gross_margin_pct",
            gold_io.safe_ratio_pct(F.col("gross_margin_eur"), F.col("net_revenue_eur")),
        )
        .withColumn(
            "budget_utilization_pct",
            gold_io.safe_ratio_pct(F.col("labor_cost_eur"), F.col("budget_eur")),
        )
        .select(*[F.round(c, 2).alias(c) if c in MONEY_COLS else F.col(c) for c in SUMMARY_SCHEMA])
    )


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> dict[str, int]:
    """Build and publish `gold_project_profitability` (+ summary)."""
    run_id = silver_io.resolve_run_id(run_id, batch_date)
    invoices = gold_io.read_silver(spark, "silver_invoices", lakehouse_root)
    timesheets = gold_io.read_silver(spark, "silver_timesheets", lakehouse_root)
    employees = gold_io.read_silver(spark, "silver_employees_scd2", lakehouse_root)
    projects = gold_io.read_silver(spark, "silver_projects", lakehouse_root).select(
        "project_id", "client_id", F.col("status").alias("project_status"), "budget_eur"
    )

    costed = costed_timesheets(timesheets, employees).cache()
    monthly = build_monthly(monthly_revenue(invoices), monthly_labor(costed), projects).cache()

    kw = {"run_id": run_id, "batch_date": batch_date, "layer": gold_io.LAYER, "table_name": TABLE}
    gold_totals = monthly.agg(F.sum("net_revenue_eur"), F.sum("labor_cost_eur")).first()
    # Every Gold row is rounded to cents, so the totals may drift by up to 1 cent per row.
    rounding_tolerance = 0.01 * monthly.count()
    extra_checks = [
        check_no_rows_matching(
            costed, F.col("hourly_rate_eur").isNull(), "timesheets_without_scd2_rate", **kw
        ),
        check_amount_reconciles(
            invoices.agg(F.sum("amount_eur")).first()[0],
            gold_totals[0],
            "net_revenue_reconciles_with_silver",
            tolerance=rounding_tolerance,
            **kw,
        ),
        check_amount_reconciles(
            costed.agg(F.sum("labor_cost_eur")).first()[0],
            gold_totals[1],
            "labor_cost_reconciles_with_silver",
            tolerance=rounding_tolerance,
            **kw,
        ),
    ]

    publish = {"batch_date": batch_date, "run_id": run_id, "lakehouse_root": lakehouse_root}
    result = {
        TABLE: gold_io.publish_gold_table(
            spark,
            monthly,
            table=TABLE,
            grain=GRAIN,
            schema=SCHEMA,
            extra_checks=extra_checks,
            **publish,
        ),
        SUMMARY_TABLE: gold_io.publish_gold_table(
            spark,
            build_summary(monthly),
            table=SUMMARY_TABLE,
            grain=["project_id"],
            schema=SUMMARY_SCHEMA,
            **publish,
        ),
    }
    monthly.unpersist()
    costed.unpersist()
    return result


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build gold_project_profitability.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("gold-project-profitability")
    try:
        print(run(spark, args.batch_date, args.lakehouse_root, args.run_id))
    finally:
        spark.stop()
