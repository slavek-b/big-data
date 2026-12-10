"""Unit tests for `gold_hr_survey_comments`: aggregated, anonymous comment counts."""

from __future__ import annotations

from datetime import date, datetime
from pathlib import Path

from spark_jobs.common import gold_io, silver_io
from spark_jobs.gold import build_hr_survey_comments as gold

DAY = "2026-01-16"
OPEN_END = date(9999, 12, 31)
PAY = "Pay is below market."


def _setup(spark, root: str) -> None:
    def write(table: str, rows: list, schema: str) -> None:
        df = spark.createDataFrame(rows, schema)
        silver_io.write_full_table(df, silver_io.silver_path(root, table))

    write(
        "silver_employees_scd2",
        [
            ("E1", "Data", "Senior", "Remote", date(2026, 1, 1), OPEN_END, True),
            ("E2", "Data", "Senior", "Remote", date(2026, 1, 1), OPEN_END, True),
        ],
        "emp_id string, department string, seniority_level string, work_mode string, "
        "valid_from date, valid_to date, is_active boolean",
    )
    write(
        "silver_survey_responses",
        [
            ("S1", "E1", datetime(2026, 1, 9, 9), date(2026, 1, 9), True, "Good team."),
            ("S2", "E2", datetime(2026, 1, 10, 9), date(2026, 1, 10), True, "Good team. "),
        ],
        "survey_id string, emp_id string, submitted_at timestamp, submitted_date date, "
        "has_overall_comment boolean, overall_comment string",
    )
    write(
        "silver_survey_answers",
        [
            ("S1", "Q03", "compensation_fairness", 1, PAY, True),
            ("S2", "Q03", "compensation_fairness", 2, PAY, True),
            ("S2", "Q04", "manager_support", 4, None, False),  # no comment -> not in the mart
        ],
        "survey_id string, question_id string, dimension string, numeric_score int, "
        "written_answer string, has_written_comment boolean",
    )


def test_comments_are_aggregated_without_employee_ids(spark, tmp_path: Path) -> None:
    root = str(tmp_path / "lakehouse")
    _setup(spark, root)
    assert gold.run(spark, DAY, root, run_id="t") == {gold.TABLE: 2}

    df = spark.read.format("delta").load(gold_io.gold_path(root, gold.TABLE))
    assert "emp_id" not in df.columns and "survey_id" not in df.columns
    rows = {r.question_id: r for r in df.collect()}
    pay = rows["Q03"]
    assert (pay.survey_wave, pay.comment_text, pay.comment_count) == ("W1", PAY, 2)
    assert pay.avg_numeric_score == 1.5
    overall = rows["OVERALL"]  # trailing space trimmed -> one comment text
    assert (overall.comment_count, overall.avg_numeric_score) == (2, None)
