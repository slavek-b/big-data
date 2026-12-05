"""Unit tests for `gold_project_profitability`: point-in-time labor cost, credit notes, margins."""

from __future__ import annotations

from datetime import date
from pathlib import Path

import pytest

from dq.framework import DQGateFailedError
from spark_jobs.common import gold_io, silver_io
from spark_jobs.gold import build_project_profitability as gold

DAY = "2026-02-28"
OPEN_END = date(9999, 12, 31)


def _setup(spark, root: str, extra_timesheets=()) -> None:
    def write(table: str, rows: list, schema: str) -> None:
        df = spark.createDataFrame(rows, schema)
        silver_io.write_full_table(df, silver_io.silver_path(root, table))

    write(
        "silver_employees_scd2",
        [
            ("E1", date(2026, 1, 1), date(2026, 1, 31), 50.0),
            ("E1", date(2026, 2, 1), OPEN_END, 60.0),  # raise from February
        ],
        "emp_id string, valid_from date, valid_to date, hourly_rate_eur double",
    )
    write(
        "silver_timesheets",
        [
            ("E1", "P1", date(2026, 1, 15), 8.0),
            ("E1", "P1", date(2026, 2, 10), 8.0),
            ("E1", "P2", date(2026, 2, 11), 2.0),
            *extra_timesheets,
        ],
        "emp_id string, project_id string, work_date date, hours double",
    )
    write(
        "silver_invoices",
        [
            ("P1", date(2026, 1, 20), 1000.0, False),
            ("P1", date(2026, 1, 25), -200.0, True),
            ("P3", date(2026, 2, 1), 500.0, False),
        ],
        "project_id string, issued_date date, amount_eur double, is_credit_note boolean",
    )
    write(
        "silver_projects",
        [
            ("P1", "C1", "Active", 2000.0),
            ("P2", "C1", "Active", 1000.0),
            ("P3", "C2", "Planned", 0.0),
        ],
        "project_id string, client_id string, status string, budget_eur double",
    )


def _read(spark, root: str, table: str) -> list:
    return spark.read.format("delta").load(gold_io.gold_path(root, table)).collect()


def test_point_in_time_labor_cost_credit_notes_and_margins(spark, tmp_path: Path) -> None:
    root = str(tmp_path / "lakehouse")
    _setup(spark, root)
    assert gold.run(spark, DAY, root, run_id="t") == {gold.TABLE: 4, gold.SUMMARY_TABLE: 3}

    monthly = {(r.project_id, r.year_month): r for r in _read(spark, root, gold.TABLE)}
    jan, feb = monthly[("P1", "2026-01")], monthly[("P1", "2026-02")]
    assert (jan.invoiced_revenue_eur, jan.credit_notes_eur, jan.net_revenue_eur) == (
        1000.0,
        -200.0,
        800.0,
    )
    assert (jan.labor_cost_eur, feb.labor_cost_eur) == (400.0, 480.0)  # rate 50 -> 60 via SCD2
    assert (jan.gross_margin_pct, feb.gross_margin_pct) == (50.0, None)  # no revenue -> NULL
    assert (feb.budget_utilization_pct, feb.cumulative_budget_utilization_pct) == (24.0, 44.0)
    assert monthly[("P3", "2026-02")].budget_utilization_pct is None  # zero budget -> NULL

    p1 = {r.project_id: r for r in _read(spark, root, gold.SUMMARY_TABLE)}["P1"]
    assert (p1.net_revenue_eur, p1.labor_cost_eur, p1.gross_margin_pct, p1.active_months) == (
        800.0,
        880.0,
        -10.0,
        2,
    )

    gold.run(spark, DAY, root, run_id="t")  # idempotent re-run
    assert len(_read(spark, root, gold.TABLE)) == 4


def test_timesheet_without_scd2_version_fails_the_gate(spark, tmp_path: Path) -> None:
    root = str(tmp_path / "lakehouse")
    _setup(spark, root, extra_timesheets=[("E9", "P1", date(2026, 1, 16), 1.0)])
    with pytest.raises(DQGateFailedError):
        gold.run(spark, DAY, root, run_id="t")
    assert not silver_io.delta_exists(spark, gold_io.gold_path(root, gold.TABLE))
