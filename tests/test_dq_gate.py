"""Unit tests for the layer DQ gates used by the Airflow DAG."""

from __future__ import annotations

from datetime import date, datetime, timezone
from pathlib import Path

import pytest

from dq.framework import DQCheckResult, DQGateFailedError, write_audit_results
from spark_jobs import dq_gate
from spark_jobs.common import silver_io

SATURDAY, MONDAY = "2026-01-03", "2026-01-05"


def _bronze(spark, root: str, skip: tuple[str, ...] = ()) -> None:
    for table in dq_gate.BRONZE_DAILY_TABLES:
        rows = [("x", date.fromisoformat(MONDAY))]
        if table not in skip and table != "fx_rates":  # no weekend FX batch
            rows.append(("x", date.fromisoformat(SATURDAY)))
        df = spark.createDataFrame(rows, "value string, _batch_date date")
        silver_io.write_full_table(df, silver_io.bronze_path(root, table))


def _audit(spark, root: str, table: str, status: str, severity: str = "ERROR") -> None:
    result = DQCheckResult(
        run_id="t",
        batch_date=date.fromisoformat(MONDAY),
        layer="gold",
        table_name=table,
        check_name="some_check",
        severity=severity,
        status=status,
        failed_count=0 if status == "PASS" else 1,
        total_count=10,
        checked_at=datetime.now(timezone.utc),
    )
    write_audit_results(spark, [result], silver_io.audit_path(root))


def test_bronze_gate_allows_empty_weekend_fx_only(spark, tmp_path: Path) -> None:
    root = str(tmp_path / "lakehouse")
    _bronze(spark, root)
    assert dq_gate.run_gate(spark, "bronze", SATURDAY, "t", root) == 6
    assert dq_gate.run_gate(spark, "bronze", MONDAY, "t", root) == 6

    _bronze(spark, root, skip=("timesheets",))
    with pytest.raises(DQGateFailedError):
        dq_gate.run_gate(spark, "bronze", SATURDAY, "t", root)


def test_audit_gate_fails_on_hard_failures_and_missing_tables(spark, tmp_path: Path) -> None:
    root = str(tmp_path / "lakehouse")
    expected = ("gold_a", "gold_b")
    _audit(spark, root, "gold_a", "PASS")
    with pytest.raises(DQGateFailedError, match="gold_b: no DQ results"):
        dq_gate.audit_gate(spark, "gold", MONDAY, root, expected)

    _audit(spark, root, "gold_b", "WARN", severity="WARN")  # soft check never blocks
    assert dq_gate.audit_gate(spark, "gold", MONDAY, root, expected) == 2

    _audit(spark, root, "gold_b", "FAIL")
    with pytest.raises(DQGateFailedError, match="gold_b.some_check"):
        dq_gate.audit_gate(spark, "gold", MONDAY, root, expected)
