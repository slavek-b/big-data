"""Silver transformation & quarantine for `silver_invoices` and `silver_expenses`.

Both are daily fact tables: one `_batch_date` partition is replaced per run (replaceWhere).

silver_invoices
- `issued_at` / `paid_at` parsed from ISO `YYYY-MM-DD` and European `DD.MM.YYYY`.
- Referential integrity vs `silver_projects`: orphan `project_id` -> quarantine
  (orphan-rate metric computed with a `left_anti` join).
- Credit notes (negative amounts) and unpaid invoices (`paid_date IS NULL`) are VALID.
- `amount_eur` via `silver_fx_rates_daily` on `issued_date` (EUR rate = 1.0).

silver_expenses
- Exact & near duplicates by `exp_id`; tie-breaker = valid row first, then the LOWEST `amount`,
  then `_source_file`. Superseded rows go to quarantine with `duplicate_exp_id`.
- `amount_eur` via `silver_fx_rates_daily` on `expense_date`.

Hard DQ: zero NULL `amount_eur`, unique business keys, non-empty Bronze partition.
Soft DQ: orphan invoice rate, duplicate rate, quarantine ratio (rule failures only).
"""

from __future__ import annotations

import argparse
from datetime import date

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from dq.checks import (
    check_non_empty_partition,
    check_quarantine_ratio,
    check_rate_threshold,
    check_unique_key,
    check_zero_null_eur,
)
from dq.framework import DQCheckResult
from spark_jobs.common import silver_io
from spark_jobs.common.spark_session import get_spark_session

CURRENCIES = ("EUR", "USD", "CZK")
VALID_DEPARTMENTS = ("Engineering", "Data", "Consulting", "Sales", "Finance", "Operations")
VALID_EXPENSE_CATEGORIES = (
    "Cloud Infrastructure",
    "Software Licenses",
    "Travel & Lodging",
    "Training",
    "Hardware",
    "Office & Events",
    "Subcontractors",
)
LINEAGE_COLS = ["_batch_date", "_ingested_at", "_source_file"]
MAX_ORPHAN_RATE = 0.02
MAX_DUPLICATE_RATE = 0.10


def _read_bronze(spark: SparkSession, table: str, batch_date: str, lakehouse_root: str | None):
    df = silver_io.read_bronze_batch(spark, table, batch_date, lakehouse_root)
    if df is None:
        raise FileNotFoundError(f"Bronze table not found: {table}")
    return df


def _rule_failures(quarantine: DataFrame, duplicate_reason: str) -> int:
    """Quarantined rows that violate at least one rule other than being a duplicate."""
    remaining = F.array_remove(F.col(silver_io.DQ_REASONS_COL), duplicate_reason)
    return quarantine.where(F.size(remaining) > 0).count()


def transform_invoices(
    spark: SparkSession, batch_date: str, lakehouse_root: str | None, run_id: str
) -> tuple[dict[str, int], list[DQCheckResult]]:
    bronze = _read_bronze(spark, "invoices", batch_date, lakehouse_root)
    projects_path = silver_io.silver_path(lakehouse_root, "silver_projects")
    if not silver_io.delta_exists(spark, projects_path):
        raise FileNotFoundError(f"Run transform_reference first: {projects_path} missing")
    projects = silver_io.read_delta(spark, projects_path).select("project_id").distinct()

    typed = (
        bronze.withColumnRenamed("issued_at", "issued_at_raw")
        .withColumnRenamed("paid_at", "paid_at_raw")
        .withColumn("inv_id", silver_io.clean_str("inv_id"))
        .withColumn("client_id", silver_io.clean_str("client_id"))
        .withColumn("project_id", silver_io.clean_str("project_id"))
        .withColumn("currency", F.upper(silver_io.clean_str("currency")))
        .withColumn("issued_date", silver_io.parse_multi_format_date("issued_at_raw"))
        .withColumn("paid_date", silver_io.parse_multi_format_date("paid_at_raw"))
    )
    with_fk = typed.join(
        F.broadcast(projects.withColumn("_project_known", F.lit(True))), "project_id", "left"
    )
    evaluated = silver_io.with_dq_reasons(
        with_fk,
        [
            (F.col("inv_id").isNull(), "missing_inv_id"),
            (F.col("client_id").isNull(), "missing_client_id"),
            (F.col("project_id").isNull(), "missing_project_id"),
            (
                F.col("project_id").isNotNull() & F.col("_project_known").isNull(),
                "orphan_project_id",
            ),
            (F.col("amount").isNull(), "missing_amount"),
            (
                F.col("currency").isNull() | ~F.col("currency").isin(*CURRENCIES),
                "invalid_currency",
            ),
            (F.col("issued_date").isNull(), "invalid_issued_date"),
            (
                silver_io.clean_str("paid_at_raw").isNotNull() & F.col("paid_date").isNull(),
                "invalid_paid_date",
            ),
            (F.col("paid_date") < F.col("issued_date"), "paid_before_issued"),
        ],
    )
    evaluated = silver_io.flag_duplicates(
        evaluated, ["inv_id"], [F.col("issued_date"), F.col("_source_file")], "duplicate_inv_id"
    ).drop("_project_known")
    evaluated = evaluated.cache()
    valid, quarantine = silver_io.split_valid_quarantine(evaluated)

    silver_batch = (
        silver_io.convert_to_eur(
            spark,
            valid,
            date_col="issued_date",
            currency_col="currency",
            amount_col="amount",
            lakehouse_root=lakehouse_root,
        )
        .withColumn("is_credit_note", F.col("amount") < 0)
        .withColumn("is_paid", F.col("paid_date").isNotNull())
        .withColumn("days_to_payment", F.datediff("paid_date", "issued_date"))
        .withColumn("net_amount_eur", F.col("amount_eur"))
        .withColumn("_silver_updated_at", F.current_timestamp())
        .select(
            "inv_id",
            "client_id",
            "project_id",
            "amount",
            "currency",
            "issued_date",
            "paid_date",
            "is_credit_note",
            "is_paid",
            "days_to_payment",
            "fx_rate_to_eur",
            "amount_eur",
            "net_amount_eur",
            "issued_at_raw",
            "paid_at_raw",
            *LINEAGE_COLS,
            "_silver_updated_at",
        )
    )
    silver_path = silver_io.silver_path(lakehouse_root, "silver_invoices")
    silver_io.write_batch_partition(silver_batch, silver_path, batch_date)
    silver_io.write_batch_partition(
        quarantine, silver_io.quarantine_path(lakehouse_root, "invoices"), batch_date
    )

    silver_all = silver_io.read_delta(spark, silver_path)
    written = silver_all.where(F.col("_batch_date") == F.lit(batch_date).cast("date"))
    n_valid, n_quarantined, n_total = written.count(), quarantine.count(), bronze.count()
    orphans = (
        typed.where(F.col("project_id").isNotNull())
        .join(projects, "project_id", "left_anti")
        .count()
    )

    kw = {
        "run_id": run_id,
        "batch_date": batch_date,
        "layer": "silver",
        "table_name": "silver_invoices",
    }
    results = [
        check_non_empty_partition(
            bronze, run_id=run_id, batch_date=batch_date, layer="bronze", table_name="invoices"
        ),
        check_zero_null_eur(written, "amount_eur", **kw),
        check_unique_key(written, ["inv_id"], **kw),
        check_rate_threshold(
            orphans, n_total, "orphan_invoice_rate", max_ratio=MAX_ORPHAN_RATE, **kw
        ),
        check_quarantine_ratio(
            n_valid,
            _rule_failures(quarantine, "duplicate_inv_id"),
            run_id=run_id,
            batch_date=batch_date,
            table_name="silver_invoices",
        ),
    ]
    evaluated.unpersist()
    return {"silver_invoices": n_valid, "quarantined_invoices": n_quarantined}, results


def transform_expenses(
    spark: SparkSession, batch_date: str, lakehouse_root: str | None, run_id: str
) -> tuple[dict[str, int], list[DQCheckResult]]:
    bronze = _read_bronze(spark, "expenses", batch_date, lakehouse_root)
    typed = (
        bronze.withColumn("amount_raw", F.col("amount"))
        .withColumn("expense_date_raw", F.col("expense_date"))
        .withColumn("exp_id", silver_io.clean_str("exp_id"))
        .withColumn("department", silver_io.clean_str("department"))
        .withColumn("category", silver_io.clean_str("category"))
        .withColumn("amount", silver_io.clean_str("amount_raw").cast("double"))
        .withColumn("currency", F.upper(silver_io.clean_str("currency")))
        .withColumn("expense_date", silver_io.parse_multi_format_date("expense_date_raw"))
    )
    evaluated = silver_io.with_dq_reasons(
        typed,
        [
            (F.col("exp_id").isNull(), "missing_exp_id"),
            (
                F.col("department").isNull() | ~F.col("department").isin(*VALID_DEPARTMENTS),
                "invalid_department",
            ),
            (
                F.col("category").isNull() | ~F.col("category").isin(*VALID_EXPENSE_CATEGORIES),
                "invalid_category",
            ),
            (F.col("amount").isNull() | (F.col("amount") <= 0), "invalid_amount"),
            (
                F.col("currency").isNull() | ~F.col("currency").isin(*CURRENCIES),
                "invalid_currency",
            ),
            (F.col("expense_date").isNull(), "invalid_expense_date"),
        ],
    )
    evaluated = silver_io.flag_duplicates(
        evaluated,
        ["exp_id"],
        [F.col("amount").asc_nulls_last(), F.col("_source_file")],
        "duplicate_exp_id",
    )
    evaluated = evaluated.cache()
    valid, quarantine = silver_io.split_valid_quarantine(evaluated)

    silver_batch = (
        silver_io.convert_to_eur(
            spark,
            valid,
            date_col="expense_date",
            currency_col="currency",
            amount_col="amount",
            lakehouse_root=lakehouse_root,
        )
        .withColumn("_silver_updated_at", F.current_timestamp())
        .select(
            "exp_id",
            "department",
            "category",
            "amount",
            "currency",
            "expense_date",
            "fx_rate_to_eur",
            "amount_eur",
            *LINEAGE_COLS,
            "_silver_updated_at",
        )
    )
    silver_path = silver_io.silver_path(lakehouse_root, "silver_expenses")
    silver_io.write_batch_partition(silver_batch, silver_path, batch_date)
    silver_io.write_batch_partition(
        quarantine, silver_io.quarantine_path(lakehouse_root, "expenses"), batch_date
    )

    silver_all = silver_io.read_delta(spark, silver_path)
    written = silver_all.where(F.col("_batch_date") == F.lit(batch_date).cast("date"))
    n_valid, n_quarantined, n_total = written.count(), quarantine.count(), bronze.count()
    n_duplicates = quarantine.where(
        F.array_contains(F.col(silver_io.DQ_REASONS_COL), "duplicate_exp_id")
    ).count()

    kw = {
        "run_id": run_id,
        "batch_date": batch_date,
        "layer": "silver",
        "table_name": "silver_expenses",
    }
    results = [
        check_non_empty_partition(
            bronze, run_id=run_id, batch_date=batch_date, layer="bronze", table_name="expenses"
        ),
        check_zero_null_eur(written, "amount_eur", **kw),
        check_unique_key(written, ["exp_id"], **kw),
        check_rate_threshold(
            n_duplicates, n_total, "duplicate_rate", max_ratio=MAX_DUPLICATE_RATE, **kw
        ),
        check_quarantine_ratio(
            n_valid,
            _rule_failures(quarantine, "duplicate_exp_id"),
            run_id=run_id,
            batch_date=batch_date,
            table_name="silver_expenses",
        ),
    ]
    evaluated.unpersist()
    return {"silver_expenses": n_valid, "quarantined_expenses": n_quarantined}, results


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> dict[str, int]:
    """Build one daily batch of `silver_invoices` and `silver_expenses`, then apply the DQ gate."""
    date.fromisoformat(batch_date)
    run_id = silver_io.resolve_run_id(run_id, batch_date)
    fx_path = silver_io.silver_path(lakehouse_root, silver_io.FX_TABLE)
    if not silver_io.delta_exists(spark, fx_path):
        raise FileNotFoundError(f"Run transform_fx_rates first: {fx_path} missing")

    inv_counts, inv_results = transform_invoices(spark, batch_date, lakehouse_root, run_id)
    exp_counts, exp_results = transform_expenses(spark, batch_date, lakehouse_root, run_id)
    silver_io.persist_and_enforce_dq(spark, inv_results + exp_results, lakehouse_root)
    return {**inv_counts, **exp_counts}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build silver_invoices and silver_expenses.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("silver-transform-invoices-expenses")
    try:
        print(run(spark, args.batch_date, args.lakehouse_root, args.run_id))
    finally:
        spark.stop()
