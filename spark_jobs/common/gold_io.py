"""Shared helpers for Gold marts.

Every mart is a full rebuild from ALL available Silver data (Silver is small enough), so
re-running any batch_date gives the same mart and never truncates it. `batch_date` only keys
the DQ audit rows.

Publishing follows write-audit-publish: validate -> persist DQ results -> overwrite the Gold table.
A failed hard check raises BEFORE the write, so the previous valid mart version stays live.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from dq.checks import (
    check_expected_schema,
    check_non_empty_table,
    check_not_null_columns,
    check_unique_key,
)
from dq.framework import DQCheckResult
from spark_jobs.common import silver_io

GOLD_ZONE = "gold"
LAYER = "gold"
BUILT_AT_COL = "_gold_built_at"


def gold_path(lakehouse_root: str | None, table: str) -> str:
    return silver_io.table_path(lakehouse_root, GOLD_ZONE, table)


def read_silver(spark: SparkSession, table: str, lakehouse_root: str | None) -> DataFrame:
    """Read a whole Silver table; Gold cannot be built without its inputs."""
    path = silver_io.silver_path(lakehouse_root, table)
    if not silver_io.delta_exists(spark, path):
        raise FileNotFoundError(f"Silver table not found: {path}")
    return silver_io.read_delta(spark, path)


def year_month(date_col: str) -> Column:
    """Calendar month as 'yyyy-MM' (sortable string, easy to filter in DuckDB / Streamlit)."""
    return F.date_format(F.col(date_col), "yyyy-MM")


def safe_ratio_pct(numerator: Column, denominator: Column, scale: int = 2) -> Column:
    """numerator / denominator * 100, rounded; NULL when the denominator is 0 or NULL."""
    return F.when(denominator.isNull() | (denominator == 0), F.lit(None).cast("double")).otherwise(
        F.round(numerator / denominator * 100, scale)
    )


def publish_gold_table(
    spark: SparkSession,
    df: DataFrame,
    *,
    table: str,
    grain: Sequence[str],
    schema: Mapping[str, str],
    batch_date: str,
    run_id: str | None = None,
    lakehouse_root: str | None = None,
    extra_checks: Sequence[DQCheckResult] = (),
) -> int:
    """Validate the mart (schema, non-null & unique grain, non-empty), audit, then overwrite it."""
    run_id = silver_io.resolve_run_id(run_id, batch_date)
    common = {"run_id": run_id, "batch_date": batch_date, "layer": LAYER, "table_name": table}

    schema_result = check_expected_schema(df, schema, **common)
    if schema_result.status == "FAIL":
        silver_io.persist_and_enforce_dq(spark, [schema_result], lakehouse_root)  # raises

    mart = df.select(*schema).withColumn(BUILT_AT_COL, F.current_timestamp()).cache()
    results = [
        schema_result,
        check_non_empty_table(mart, **common),
        check_not_null_columns(mart, grain, **common),
        check_unique_key(mart, grain, **common),
        *extra_checks,
    ]
    silver_io.persist_and_enforce_dq(spark, results, lakehouse_root)

    rows = mart.count()
    silver_io.write_full_table(mart, gold_path(lakehouse_root, table))
    mart.unpersist()
    return rows
