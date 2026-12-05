"""Unit tests for `gold_hr_enps_analytics`: waves, eNPS, drivers, attrition."""

from __future__ import annotations

from datetime import date, datetime
from pathlib import Path

from spark_jobs.common import gold_io, silver_io
from spark_jobs.gold import build_hr_enps_analytics as gold

DAY = "2026-02-27"
OPEN_END = date(9999, 12, 31)
DATA = ("Data", "Senior", "Remote")
SALES = ("Sales", "Mid", "Onsite")


def _setup(spark, root: str) -> None:
    def write(table: str, rows: list, schema: str) -> None:
        df = spark.createDataFrame(rows, schema)
        silver_io.write_full_table(df, silver_io.silver_path(root, table))

    write(
        "silver_employees_scd2",
        [
            ("E1", *DATA, date(2026, 1, 1), OPEN_END, True, None, None),
            ("E2", *DATA, date(2026, 1, 1), date(2026, 1, 31), True, None, None),
            ("E2", *DATA, date(2026, 2, 1), OPEN_END, False, date(2026, 2, 1), "voluntary"),
            ("E3", *SALES, date(2026, 1, 1), OPEN_END, True, None, None),  # never responds
        ],
        "emp_id string, department string, seniority_level string, work_mode string, "
        "valid_from date, valid_to date, is_active boolean, termination_date date, "
        "churn_type string",
    )

    def response(survey_id: str, emp_id: str, day: date, score: int, category: str) -> tuple:
        submitted_at = datetime(day.year, day.month, day.day, 9)
        return (survey_id, emp_id, submitted_at, day, score, True, category)

    write(
        "silver_survey_responses",
        [
            response("S1", "E1", date(2026, 1, 9), 10, "Promoter"),  # superseded by S3 (same wave)
            response("S2", "E2", date(2026, 1, 10), 3, "Detractor"),
            response("S3", "E1", date(2026, 1, 12), 9, "Promoter"),
            response("S4", "E1", date(2026, 2, 20), 7, "Passive"),  # gap > 7 days -> wave W2
        ],
        "survey_id string, emp_id string, submitted_at timestamp, submitted_date date, "
        "enps_score int, has_valid_enps boolean, enps_category string",
    )
    write(
        "silver_survey_answers",
        [("S1", "Q02", 1), ("S2", "Q02", 3), ("S3", "Q02", 5), ("S4", "Q02", 4)],
        "survey_id string, question_id string, numeric_score int",
    )


def test_waves_enps_drivers_and_attrition(spark, tmp_path: Path) -> None:
    root = str(tmp_path / "lakehouse")
    _setup(spark, root)
    assert gold.run(spark, DAY, root, run_id="t") == {gold.TABLE: 4}

    df = spark.read.format("delta").load(gold_io.gold_path(root, gold.TABLE))
    rows = {(r.department, r.survey_wave): r for r in df.collect()}
    w1 = rows[("Data", "W1")]
    assert (w1.wave_start, w1.wave_end) == (date(2026, 1, 9), date(2026, 1, 12))
    assert (w1.headcount, w1.respondent_count, w1.response_rate_pct) == (2, 2, 100.0)
    assert (w1.promoter_count, w1.detractor_count, w1.enps_score) == (1, 1, 0.0)
    assert w1.avg_q02_work_life_balance == 4.0  # (S3 = 5 + S2 = 3) / 2, S1 superseded
    assert (w1.voluntary_leavers, w1.voluntary_attrition_rate) == (1, 50.0)  # E2 left 2026-02-01

    w2 = rows[("Data", "W2")]
    assert (w2.headcount, w2.respondent_count, w2.passive_count) == (1, 1, 1)  # E2 already gone
    assert (w2.enps_score, w2.voluntary_attrition_rate) == (0.0, 0.0)

    sales = rows[("Sales", "W1")]
    assert (sales.headcount, sales.respondent_count, sales.enps_score) == (1, 0, None)

    gold.run(spark, DAY, root, run_id="t")  # idempotent re-run
    assert df.count() == 4
