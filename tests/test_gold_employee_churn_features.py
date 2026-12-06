"""Unit tests for `gold_employee_churn_features`: snapshot cut, features, leak-free targets."""

from __future__ import annotations

from datetime import date, datetime
from pathlib import Path

from spark_jobs.common import gold_io, silver_io
from spark_jobs.gold import build_employee_churn_features as gold

DAY = "2026-07-19"
OPEN_END = date(9999, 12, 31)
SNAPSHOT = date(2026, 1, 13)  # Wave 1 = 2026-01-09..12 -> snapshot is the next day


def _setup(spark, root: str) -> None:
    def write(table: str, rows: list, schema: str) -> None:
        df = spark.createDataFrame(rows, schema)
        silver_io.write_full_table(df, silver_io.silver_path(root, table))

    def version(emp, frm, to, active, rate, term=None, churn=None, dept="Data") -> tuple:
        hire, promo = date(2020, 1, 13), date(2025, 7, 13)
        attributes = (dept, "Senior", "Remote", "M1", 10, rate, hire, promo)
        return (emp, frm, to, active, *attributes, term, churn)

    write(
        "silver_employees_scd2",
        [
            version("E1", date(2026, 1, 1), OPEN_END, True, 60.0),
            version("E2", date(2026, 1, 1), date(2026, 2, 9), True, 40.0),
            version("E2", date(2026, 2, 10), OPEN_END, False, 40.0, date(2026, 2, 10), "voluntary"),
            version("E3", date(2026, 1, 1), date(2026, 5, 31), True, 50.0),
            version("E3", date(2026, 6, 1), OPEN_END, False, 50.0, date(2026, 6, 1), "involuntary"),
            version("E4", date(2026, 1, 1), date(2026, 1, 9), True, 30.0, dept="Sales"),
            version("E4", date(2026, 1, 10), OPEN_END, False, 30.0, date(2026, 1, 10), "voluntary"),
        ],
        "emp_id string, valid_from date, valid_to date, is_active boolean, department string, "
        "seniority_level string, work_mode string, manager_id string, distance_km int, "
        "hourly_rate_eur double, hire_date date, last_promotion_date date, "
        "termination_date date, churn_type string",
    )
    write(
        "silver_timesheets",
        [
            ("E1", date(2026, 1, 5), 8.0),
            ("E1", date(2026, 1, 6), 6.0),
            ("E1", date(2026, 1, 10), 4.0),  # Saturday
            ("E1", date(2026, 1, 20), 10.0),  # after the snapshot -> ignored
        ],
        "emp_id string, work_date date, hours double",
    )
    write(
        "silver_survey_responses",
        [
            ("S1", "E1", datetime(2026, 1, 9, 9), date(2026, 1, 9), 9),
            ("S2", "E1", datetime(2026, 1, 12, 9), date(2026, 1, 12), 6),  # latest in Wave 1
            ("S3", "E1", datetime(2026, 2, 20, 9), date(2026, 2, 20), 10),  # Wave 2 -> ignored
        ],
        "survey_id string, emp_id string, submitted_at timestamp, submitted_date date, "
        "enps_score int",
    )
    write(
        "silver_survey_answers",
        [("S1", "Q02", 5), ("S2", "Q02", 2), ("S3", "Q02", 4)],
        "survey_id string, question_id string, numeric_score int",
    )


def test_snapshot_features_and_leak_free_targets(spark, tmp_path: Path) -> None:
    root = str(tmp_path / "lakehouse")
    _setup(spark, root)
    assert gold.run(spark, DAY, root, run_id="t") == {gold.TABLE: 3}  # E4 left before snapshot

    df = spark.read.format("delta").load(gold_io.gold_path(root, gold.TABLE))
    rows = {r.emp_id: r for r in df.collect()}
    e1, e2, e3 = rows["E1"], rows["E2"], rows["E3"]
    assert e1.snapshot_date == SNAPSHOT
    assert (e1.peer_median_rate_eur, e1.compa_ratio, e2.compa_ratio) == (50.0, 1.2, 0.8)
    assert (e1.tenure_years, e1.months_since_promotion) == (6.0, 6.0)
    assert (e1.early_days_logged, e1.early_total_hours, e1.early_weekend_days) == (3, 18.0, 1)
    assert e1.early_avg_daily_hours == 6.0
    assert (e1.responded_wave1, e1.wave1_enps_score, e1.q02_work_life_balance) == (True, 6.0, 2.0)
    assert (e2.responded_wave1, e2.wave1_enps_score, e2.early_days_logged) == (False, None, 0)

    assert (e1.churned_within_quarter, e2.churned_within_quarter) == (0, 1)
    assert e2.churned_voluntarily_within_quarter == 1
    assert e3.churned_within_quarter == 0  # terminated after the 90-day horizon

    gold.run(spark, DAY, root, run_id="t")  # idempotent re-run
    assert df.count() == 3
