"""Unit tests for `gold_department_finance`: expenses, headcount, capacity, utilization."""

from __future__ import annotations

from datetime import date
from pathlib import Path

from spark_jobs.common import gold_io, silver_io
from spark_jobs.gold import build_department_finance as gold

DAY = "2026-01-16"
OPEN_END = date(9999, 12, 31)


def _setup(spark, root: str) -> None:
    def write(table: str, rows: list, schema: str) -> None:
        df = spark.createDataFrame(rows, schema)
        silver_io.write_full_table(df, silver_io.silver_path(root, table))

    write(
        "silver_employees_scd2",
        [
            ("E1", "Data", date(2026, 1, 1), OPEN_END, True, 50.0),
            ("E2", "Data", date(2026, 1, 1), date(2026, 1, 14), True, 40.0),
            ("E2", "Data", date(2026, 1, 15), OPEN_END, False, 40.0),  # terminated 2026-01-15
        ],
        "emp_id string, department string, valid_from date, valid_to date, "
        "is_active boolean, hourly_rate_eur double",
    )
    write(
        "silver_timesheets",
        [
            ("E1", date(2026, 1, 5), 8.0),  # Monday - first work_date
            ("E2", date(2026, 1, 6), 4.0),
            ("E1", date(2026, 1, 10), 6.0),  # Saturday: billable, but adds no capacity
            ("E1", date(2026, 1, 16), 0.0),  # Friday - last work_date
        ],
        "emp_id string, work_date date, hours double",
    )
    write(
        "silver_expenses",
        [
            ("Data", "Hardware", date(2026, 1, 7), 100.0),
            ("Data", "Hardware", date(2026, 1, 8), 300.0),
            ("Data", "Training", date(2026, 1, 9), 100.0),
            ("Sales", "Travel & Lodging", date(2026, 1, 9), 50.0),  # no employees -> WARN
        ],
        "department string, category string, expense_date date, amount_eur double",
    )


def test_expenses_headcount_capacity_and_utilization(spark, tmp_path: Path) -> None:
    root = str(tmp_path / "lakehouse")
    _setup(spark, root)
    assert gold.run(spark, DAY, root, run_id="t") == {gold.TABLE: 3}

    df = spark.read.format("delta").load(gold_io.gold_path(root, gold.TABLE))
    rows = {(r.department, r.category): r for r in df.collect()}
    hardware = rows[("Data", "Hardware")]
    assert (hardware.expense_count, hardware.total_expense_eur, hardware.avg_expense_eur) == (
        2,
        400.0,
        200.0,
    )
    assert hardware.expense_share_pct == 80.0
    # 10 weekdays (Jan 5-16): E1 active 10, E2 active 8 (until Jan 14) -> 18 employee-days
    assert (hardware.headcount, hardware.avg_daily_headcount, hardware.capacity_hours) == (
        2,
        1.8,
        144.0,
    )
    assert (hardware.billable_hours, hardware.labor_cost_eur) == (18.0, 860.0)
    assert hardware.billable_utilization_pct == 12.5  # 18 h / 144 h
    assert rows[("Data", "Training")].headcount == 2  # department metrics repeat per category
    assert rows[("Sales", "Travel & Lodging")].headcount is None  # WARN only, still published

    gold.run(spark, DAY, root, run_id="t")  # idempotent re-run
    assert df.count() == 3
