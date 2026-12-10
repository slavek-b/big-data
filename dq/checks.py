"""Reusable Data Quality checks for Bronze, Silver and Gold layers.

Every check returns a `DQCheckResult` (see `dq.framework`) so results can be persisted to
`dq_audit_results` and enforced by `enforce_dq_gate`:
- severity ERROR + failure -> status FAIL (hard gate, the task/pipeline fails)
- severity WARN  + failure -> status WARN (metric logged, pipeline continues)
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from datetime import date, datetime, timezone
from functools import reduce
from operator import or_

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

from dq.framework import DQCheckResult, _parse_batch_date


def _build_result(
    *,
    run_id: str,
    batch_date: str | date,
    layer: str,
    table_name: str,
    check_name: str,
    severity: str,
    failed_count: int,
    total_count: int,
    is_failed: bool | None = None,
) -> DQCheckResult:
    """Create a `DQCheckResult`; `is_failed` overrides the default `failed_count > 0` rule."""
    failed = failed_count > 0 if is_failed is None else is_failed
    sev = severity.upper()
    if not failed:
        status = "PASS"
    elif sev == "WARN":
        status = "WARN"
    else:
        status = "FAIL"
    return DQCheckResult(
        run_id=run_id,
        batch_date=_parse_batch_date(batch_date),
        layer=layer,
        table_name=table_name,
        check_name=check_name,
        severity=sev,
        status=status,
        failed_count=int(failed_count),
        total_count=int(total_count),
        checked_at=datetime.now(timezone.utc),
    )


def check_unique_key(
    df: DataFrame,
    key_columns: Sequence[str],
    *,
    run_id: str,
    batch_date: str | date,
    layer: str,
    table_name: str,
    severity: str = "ERROR",
) -> DQCheckResult:
    """Verify uniqueness of a primary/composite key; failed_count = number of surplus rows."""
    total = df.count()
    surplus = (
        df.groupBy(*key_columns)
        .count()
        .where(F.col("count") > 1)
        .agg(F.coalesce(F.sum(F.col("count") - 1), F.lit(0)).alias("surplus"))
        .first()["surplus"]
    )
    return _build_result(
        run_id=run_id,
        batch_date=batch_date,
        layer=layer,
        table_name=table_name,
        check_name=f"unique_{'_'.join(key_columns)}",
        severity=severity,
        failed_count=surplus,
        total_count=total,
    )


def check_non_empty_partition(
    df: DataFrame,
    *,
    run_id: str,
    batch_date: str | date,
    layer: str,
    table_name: str,
    allow_weekends_empty: bool = False,
    severity: str = "ERROR",
) -> DQCheckResult:
    """Verify the `batch_date` partition has >0 rows (weekends may be empty, e.g. fx_rates)."""
    parsed = _parse_batch_date(batch_date)
    scoped = df.where(F.col("_batch_date") == F.lit(parsed)) if "_batch_date" in df.columns else df
    total = scoped.count()
    is_weekend = parsed.weekday() >= 5
    failed = total == 0 and not (allow_weekends_empty and is_weekend)
    return _build_result(
        run_id=run_id,
        batch_date=batch_date,
        layer=layer,
        table_name=table_name,
        check_name="non_empty_partition",
        severity=severity,
        failed_count=1 if failed else 0,
        total_count=total,
    )


def check_scd2_no_overlaps(
    df: DataFrame,
    *,
    run_id: str,
    batch_date: str | date,
    layer: str = "silver",
    table_name: str = "silver_employees_scd2",
    severity: str = "ERROR",
    key_column: str = "emp_id",
    valid_from_col: str = "valid_from",
    valid_to_col: str = "valid_to",
) -> DQCheckResult:
    """Verify closed `[valid_from, valid_to]` intervals never overlap per key and are ordered."""
    window = Window.partitionBy(key_column).orderBy(valid_from_col)
    with_next = df.withColumn("_next_from", F.lead(valid_from_col).over(window))
    bad = with_next.where(
        (F.col(valid_to_col) < F.col(valid_from_col))
        | (F.col("_next_from").isNotNull() & (F.col("_next_from") <= F.col(valid_to_col)))
    )
    return _build_result(
        run_id=run_id,
        batch_date=batch_date,
        layer=layer,
        table_name=table_name,
        check_name="scd2_no_overlapping_intervals",
        severity=severity,
        failed_count=bad.count(),
        total_count=df.count(),
    )


def check_zero_null_eur(
    df: DataFrame,
    eur_column: str,
    *,
    run_id: str,
    batch_date: str | date,
    layer: str,
    table_name: str,
    severity: str = "ERROR",
) -> DQCheckResult:
    """Verify zero NULL EUR amounts after FX conversion (invoices & expenses)."""
    return _build_result(
        run_id=run_id,
        batch_date=batch_date,
        layer=layer,
        table_name=table_name,
        check_name=f"zero_null_{eur_column}",
        severity=severity,
        failed_count=df.where(F.col(eur_column).isNull()).count(),
        total_count=df.count(),
    )


def check_no_rows_matching(
    df: DataFrame,
    condition: Column | str,
    check_name: str,
    *,
    run_id: str,
    batch_date: str | date,
    layer: str,
    table_name: str,
    severity: str = "ERROR",
) -> DQCheckResult:
    """Generic check: fails/warns when any row matches `condition` (NULL counts as no match)."""
    cond = F.expr(condition) if isinstance(condition, str) else condition
    return _build_result(
        run_id=run_id,
        batch_date=batch_date,
        layer=layer,
        table_name=table_name,
        check_name=check_name,
        severity=severity,
        failed_count=df.where(cond).count(),
        total_count=df.count(),
    )


def check_rate_threshold(
    failed_count: int,
    total_count: int,
    check_name: str,
    *,
    max_ratio: float,
    run_id: str,
    batch_date: str | date,
    layer: str,
    table_name: str,
    severity: str = "WARN",
) -> DQCheckResult:
    """Generic ratio check: fails/warns when failed_count / total_count > max_ratio."""
    ratio = failed_count / total_count if total_count else 0.0
    return _build_result(
        run_id=run_id,
        batch_date=batch_date,
        layer=layer,
        table_name=table_name,
        check_name=check_name,
        severity=severity,
        failed_count=failed_count,
        total_count=total_count,
        is_failed=ratio > max_ratio,
    )


def check_quarantine_ratio(
    valid_count: int,
    quarantined_count: int,
    *,
    max_ratio: float = 0.08,
    run_id: str,
    batch_date: str | date,
    layer: str = "silver",
    table_name: str,
    severity: str = "WARN",
) -> DQCheckResult:
    """Emit WARN when quarantined_count / (valid_count + quarantined_count) > max_ratio."""
    return check_rate_threshold(
        quarantined_count,
        valid_count + quarantined_count,
        f"quarantine_ratio_max_{round(max_ratio * 100)}pct",
        max_ratio=max_ratio,
        run_id=run_id,
        batch_date=batch_date,
        layer=layer,
        table_name=table_name,
        severity=severity,
    )


def check_expected_schema(
    df: DataFrame,
    expected: Mapping[str, str],
    *,
    run_id: str,
    batch_date: str | date,
    layer: str,
    table_name: str,
    severity: str = "ERROR",
) -> DQCheckResult:
    """Every expected column exists with the expected type (`DataType.simpleString()`).

    failed_count = number of missing or wrongly typed columns.
    """
    actual = {field.name: field.dataType.simpleString() for field in df.schema.fields}
    failed = sum(1 for name, dtype in expected.items() if actual.get(name) != dtype)
    return _build_result(
        run_id=run_id,
        batch_date=batch_date,
        layer=layer,
        table_name=table_name,
        check_name="expected_schema",
        severity=severity,
        failed_count=failed,
        total_count=len(expected),
    )


def check_not_null_columns(
    df: DataFrame,
    columns: Sequence[str],
    *,
    run_id: str,
    batch_date: str | date,
    layer: str,
    table_name: str,
    severity: str = "ERROR",
) -> DQCheckResult:
    """No NULL in any of the (primary key / grain) columns; failed_count = offending rows."""
    any_null = reduce(or_, [F.col(c).isNull() for c in columns])
    return _build_result(
        run_id=run_id,
        batch_date=batch_date,
        layer=layer,
        table_name=table_name,
        check_name=f"not_null_{'_'.join(columns)}",
        severity=severity,
        failed_count=df.where(any_null).count(),
        total_count=df.count(),
    )


def check_non_empty_table(
    df: DataFrame,
    *,
    run_id: str,
    batch_date: str | date,
    layer: str,
    table_name: str,
    severity: str = "ERROR",
) -> DQCheckResult:
    """A rebuilt mart must contain at least one row."""
    total = df.count()
    return _build_result(
        run_id=run_id,
        batch_date=batch_date,
        layer=layer,
        table_name=table_name,
        check_name="non_empty_table",
        severity=severity,
        failed_count=0 if total else 1,
        total_count=total,
        is_failed=total == 0,
    )


def check_amount_reconciles(
    expected: float | None,
    actual: float | None,
    check_name: str,
    *,
    run_id: str,
    batch_date: str | date,
    layer: str,
    table_name: str,
    tolerance: float = 1.0,
    severity: str = "ERROR",
) -> DQCheckResult:
    """A Gold total must equal its Silver source total (within a rounding tolerance in EUR).

    failed_count = absolute difference (rounded), total_count = expected total (rounded).
    """
    difference = abs((expected or 0.0) - (actual or 0.0))
    return _build_result(
        run_id=run_id,
        batch_date=batch_date,
        layer=layer,
        table_name=table_name,
        check_name=check_name,
        severity=severity,
        failed_count=round(difference),
        total_count=round(abs(expected or 0.0)),
        is_failed=difference > tolerance,
    )
