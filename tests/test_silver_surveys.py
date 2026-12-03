"""Unit tests for silver_survey_responses & silver_survey_answers."""

from __future__ import annotations

import json
from datetime import date, datetime
from pathlib import Path

from spark_jobs.common import silver_io
from spark_jobs.silver import transform_surveys

DAY = "2026-01-09"
BATCH = date.fromisoformat(DAY)
BRONZE_SURVEY_SCHEMA = (
    "survey_id string, emp_id string, submitted_at string, enps_score bigint, "
    "overall_comment string, answers string, "
    "_corrupt_record string, _batch_date date, _ingested_at timestamp, _source_file string"
)


def _answers(enps: int, overrides: dict | None = None) -> str:
    rows = [
        {
            "question_id": "Q01",
            "dimension": "enps",
            "numeric_score": enps,
            "written_answer": "enps comment",
        }
    ]
    rows += [
        {
            "question_id": f"Q{i:02d}",
            "dimension": f"driver_{i}",
            "numeric_score": 4,
            "written_answer": f"comment {i}",
        }
        for i in range(2, 11)
    ]
    for position, (qid, score, written) in (overrides or {}).items():
        rows[position] = {
            **rows[position],
            "question_id": qid,
            "numeric_score": score,
            "written_answer": written,
        }
    return json.dumps(rows)


SURVEYS = [
    ("SRV-1", "E1", f"{DAY}T08:00:00Z", 9, "great", _answers(9)),
    ("SRV-1", "E1", f"{DAY}T08:00:00Z", 9, "great", _answers(9)),
    (
        "SRV-2",
        "E2",
        f"{DAY}T09:00:00Z",
        7,
        "ok",
        _answers(7, {3: ("Q04", 11, "too high"), 4: ("Q05", 3, "   ")}),
    ),
    ("SRV-3", "E3", f"{DAY}T10:00:00Z", -1, "hmm", _answers(-1)),
    ("SRV-4", "E9", f"{DAY}T11:00:00Z", 8, "who", _answers(8)),
    ("SRV-5", "E4", f"{DAY}T12:00:00Z", 5, "bad", "not json"),
    ("SRV-6", "E5", f"{DAY}T13:00:00Z", 3, "meh", _answers(3, {9: ("Q99", 2, "x")})),
]


def _setup(spark, root: str) -> None:
    rows = [(*s, None, BATCH, datetime(2026, 1, 9), "file:///surveys/part-000") for s in SURVEYS]
    bronze = spark.createDataFrame(rows, BRONZE_SURVEY_SCHEMA)
    silver_io.write_batch_partition(bronze, silver_io.bronze_path(root, "employee_surveys"), DAY)

    drivers = [(f"Q{i:02d}", f"driver_{i}", 1, 5) for i in range(2, 11)]
    questions = [("Q01", "enps", 0, 10), *drivers]
    silver_io.write_full_table(
        spark.createDataFrame(
            questions, "question_id string, dimension string, scale_min int, scale_max int"
        ),
        silver_io.silver_path(root, "silver_survey_questions"),
    )
    silver_io.write_full_table(
        spark.createDataFrame([(e,) for e in ("E1", "E2", "E3", "E4", "E5")], "emp_id string"),
        silver_io.silver_path(root, "silver_employees_scd2"),
    )


def _load(spark, path: str):
    return spark.read.format("delta").load(path)


def test_responses_answers_quarantine_and_idempotency(spark, tmp_path: Path) -> None:
    root = str(tmp_path / "lakehouse")
    _setup(spark, root)

    for _ in range(2):
        counts = transform_surveys.run(spark, DAY, root, run_id="test")
    assert counts == {
        "silver_survey_responses": 4,
        "quarantined_survey_responses": 3,
        "silver_survey_answers": 37,
        "quarantined_survey_answers": 3,
    }

    responses = _load(spark, silver_io.silver_path(root, "silver_survey_responses"))
    categories = {
        r["survey_id"]: (r["enps_category"], r["has_valid_enps"]) for r in responses.collect()
    }
    assert categories == {
        "SRV-1": ("Promoter", True),
        "SRV-2": ("Passive", True),
        "SRV-3": (None, False),
        "SRV-6": ("Detractor", True),
    }
    q_responses = _load(spark, silver_io.quarantine_path(root, "survey_responses"))
    assert sorted(sorted(r["dq_reasons"]) for r in q_responses.collect()) == [
        ["duplicate_survey_id"],
        ["invalid_answers"],
        ["unknown_emp_id"],
    ]

    q_answers = _load(spark, silver_io.quarantine_path(root, "survey_answers"))
    assert {(r["survey_id"], r["question_id"]): r["dq_reasons"] for r in q_answers.collect()} == {
        ("SRV-2", "Q04"): ["score_out_of_range"],
        ("SRV-3", "Q01"): ["score_out_of_range"],
        ("SRV-6", "Q99"): ["unknown_question_id"],
    }

    answers = _load(spark, silver_io.silver_path(root, "silver_survey_answers"))
    blank = answers.filter("survey_id = 'SRV-2' AND question_id = 'Q05'").first()
    assert (blank["written_answer"], blank["has_written_comment"]) == (None, False)


def test_day_without_bronze_survey_table_is_skipped(spark, tmp_path: Path) -> None:
    root = str(tmp_path / "lakehouse")
    assert transform_surveys.run(spark, "2026-01-02", root, run_id="test") == {
        "silver_survey_responses": 0,
        "quarantined_survey_responses": 0,
        "silver_survey_answers": 0,
        "quarantined_survey_answers": 0,
    }
