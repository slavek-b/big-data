"""Shared Silver-layer helpers: paths, cleansing, quarantine routing, dedup, FX and DQ."""

from __future__ import annotations

import uuid
from collections.abc import Sequence
from datetime import date

from delta.tables import DeltaTable
from pyspark.sql import Column, DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from dq.framework import DQCheckResult, enforce_dq_gate, write_audit_results
from spark_jobs.common.spark_session import get_lakehouse_root, join_path

DQ_REASONS_COL = "dq_reasons"
CORRUPT_RECORD_COL = "_corrupt_record"
FX_TABLE = "silver_fx_rates_daily"
OPEN_END_DATE = date(9999, 12, 31)  # SCD2 sentinel `valid_to` for current versions

ISO_DATE_RE = r"^\d{4}-\d{2}-\d{2}$"
EU_DATE_RE = r"^\d{2}\.\d{2}\.\d{4}$"


# --------------------------------------------------------------------------- paths
def table_path(lakehouse_root: str | None, zone: str, table: str) -> str:
    return join_path(get_lakehouse_root(lakehouse_root), zone, table)


def bronze_path(lakehouse_root: str | None, table: str) -> str:
    return table_path(lakehouse_root, "bronze", table)


def silver_path(lakehouse_root: str | None, table: str) -> str:
    return table_path(lakehouse_root, "silver", table)


def quarantine_path(lakehouse_root: str | None, table: str) -> str:
    return table_path(lakehouse_root, "silver_quarantine", table)


def audit_path(lakehouse_root: str | None) -> str:
    return table_path(lakehouse_root, "dq", "dq_audit_results")


def resolve_run_id(run_id: str | None, batch_date: str) -> str:
    return run_id or f"manual-{batch_date}-{uuid.uuid4().hex[:8]}"


# --------------------------------------------------------------------------- reading
def delta_exists(spark: SparkSession, path: str) -> bool:
    return DeltaTable.isDeltaTable(spark, path)


def read_delta(spark: SparkSession, path: str) -> DataFrame:
    return spark.read.format("delta").load(path)


def read_bronze_batch(
    spark: SparkSession,
    table: str,
    batch_date: str,
    lakehouse_root: str | None = None,
) -> DataFrame | None:
    """Return Bronze rows of one `_batch_date`, or None if the Bronze table does not exist yet."""
    date.fromisoformat(batch_date)
    path = bronze_path(lakehouse_root, table)
    if not delta_exists(spark, path):
        return None
    return read_delta(spark, path).where(F.col("_batch_date") == F.lit(batch_date).cast("date"))


# --------------------------------------------------------------------------- cleansing
def clean_str(column_name: str) -> Column:
    """Trim a string column and turn empty strings into NULL."""
    trimmed = F.trim(F.col(column_name))
    return F.when(F.length(trimmed) == 0, F.lit(None).cast("string")).otherwise(trimmed)


def parse_multi_format_date(column_name: str) -> Column:
    """Parse `YYYY-MM-DD` or `DD.MM.YYYY` strings into DATE (anything else -> NULL)."""
    raw = F.trim(F.col(column_name))
    return (
        F.when(raw.rlike(ISO_DATE_RE), F.to_date(raw, "yyyy-MM-dd"))
        .when(raw.rlike(EU_DATE_RE), F.to_date(raw, "dd.MM.yyyy"))
        .otherwise(F.lit(None).cast("date"))
    )


# --------------------------------------------------------------------------- quarantine
def with_dq_reasons(df: DataFrame, rules: Sequence[tuple[Column, str]]) -> DataFrame:
    """Add `dq_reasons: array<string>` listing every rule the row violates.

    Each rule is `(condition_marking_row_invalid, reason_name)`. A NULL condition counts as
    "not violated", so write explicit `IS NULL` rules where NULL itself is an error.
    Rows with a non-NULL `_corrupt_record` from Bronze automatically get `corrupt_record`.
    """
    all_rules = list(rules)
    if CORRUPT_RECORD_COL in df.columns:
        all_rules.insert(0, (F.col(CORRUPT_RECORD_COL).isNotNull(), "corrupt_record"))
    reasons = F.array(
        *[F.when(F.coalesce(cond, F.lit(False)), F.lit(name)) for cond, name in all_rules]
    )
    return df.withColumn(DQ_REASONS_COL, F.filter(reasons, lambda r: r.isNotNull()))


def split_valid_quarantine(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Split on `dq_reasons`: (valid rows without DQ columns, quarantined rows with reasons)."""
    is_invalid = F.size(DQ_REASONS_COL) > 0
    quarantine = df.filter(is_invalid).withColumn("_quarantined_at", F.current_timestamp())
    valid = df.filter(~is_invalid).drop(DQ_REASONS_COL)
    if CORRUPT_RECORD_COL in valid.columns:
        valid = valid.drop(CORRUPT_RECORD_COL)
    return valid, quarantine


def deduplicate(df: DataFrame, key_columns: Sequence[str], order_by: Sequence[Column]) -> DataFrame:
    """Keep exactly one row per key: the first one by the deterministic `order_by` rule."""
    window = Window.partitionBy(*key_columns).orderBy(*order_by)
    return df.withColumn("_rn", F.row_number().over(window)).filter("_rn = 1").drop("_rn")


def flag_duplicates(
    df: DataFrame,
    key_columns: Sequence[str],
    order_by: Sequence[Column],
    reason: str,
) -> DataFrame:
    """Keep the best row per key; add `reason` to `dq_reasons` of all other rows (-> quarantine).

    Ranking is deterministic: rows without dq_reasons win first, then `order_by` decides.
    Must be called AFTER `with_dq_reasons`.
    """
    window = Window.partitionBy(*key_columns).orderBy(F.size(DQ_REASONS_COL).asc(), *order_by)
    ranked = df.withColumn("_dup_rank", F.row_number().over(window))
    return ranked.withColumn(
        DQ_REASONS_COL,
        F.when(
            F.col("_dup_rank") > 1,
            F.array_union(F.col(DQ_REASONS_COL), F.array(F.lit(reason))),
        ).otherwise(F.col(DQ_REASONS_COL)),
    ).drop("_dup_rank")


# --------------------------------------------------------------------------- writing
def write_batch_partition(df: DataFrame, path: str, batch_date: str) -> None:
    """Idempotently replace one `_batch_date` partition (an empty df clears the partition)."""
    date.fromisoformat(batch_date)
    (
        df.write.format("delta")
        .mode("overwrite")
        .option("replaceWhere", f"_batch_date = DATE'{batch_date}'")
        .partitionBy("_batch_date")
        .save(path)
    )


def write_full_table(df: DataFrame, path: str) -> None:
    """Overwrite a whole table (dimensions, FX spine, SCD2 rebuild)."""
    df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(path)


# --------------------------------------------------------------------------- FX
def convert_to_eur(
    spark: SparkSession,
    df: DataFrame,
    *,
    date_col: str,
    currency_col: str,
    amount_col: str,
    rate_out_col: str = "fx_rate_to_eur",
    eur_out_col: str = "amount_eur",
    lakehouse_root: str | None = None,
) -> DataFrame:
    """Add EUR rate and EUR amount using `silver_fx_rates_daily` (EUR rows use rate 1.0).

    Contract of `silver_fx_rates_daily`: `rate_date DATE, currency_from, currency_to, rate`.
    Missing rates stay NULL -> caught by the hard `check_zero_null_eur` DQ check.
    """
    fx = (
        read_delta(spark, silver_path(lakehouse_root, FX_TABLE))
        .where(F.col("currency_to") == "EUR")
        .select(
            F.col("rate_date").alias("_fx_date"),
            F.col("currency_from").alias("_fx_ccy"),
            F.col("rate").alias("_fx_rate"),
        )
    )
    joined = df.join(
        F.broadcast(fx),
        (F.col(date_col) == F.col("_fx_date")) & (F.col(currency_col) == F.col("_fx_ccy")),
        "left",
    )
    rate = F.when(F.col(currency_col) == "EUR", F.lit(1.0)).otherwise(F.col("_fx_rate"))
    return (
        joined.withColumn(rate_out_col, rate)
        .withColumn(eur_out_col, F.round(F.col(amount_col) * F.col(rate_out_col), 2))
        .drop("_fx_date", "_fx_ccy", "_fx_rate")
    )


# --------------------------------------------------------------------------- DQ
def persist_and_enforce_dq(
    spark: SparkSession,
    results: Sequence[DQCheckResult],
    lakehouse_root: str | None = None,
) -> None:
    """Write all results of one job to `dq_audit_results` in ONE call, then apply the gate.

    `write_audit_results` replaces records per (batch_date, layer, table_name), so two
    separate calls for the same table would delete each other's rows.
    """
    write_audit_results(spark, results, audit_path(lakehouse_root))
    enforce_dq_gate(results)
