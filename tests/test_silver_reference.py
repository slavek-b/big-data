"""Unit tests for Silver reference dimensions: silver_projects & silver_survey_questions."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from dq.framework import DQGateFailedError
from spark_jobs.bronze import ingest_reference
from spark_jobs.common import silver_io
from spark_jobs.silver import transform_reference

BATCH = "2026-01-14"

PROJECTS_CSV = (
    "project_id,client_id,budget_eur,status\n"
    "PRJ_0001,CLI_0002,1000.0,Active\n"
    "PRJ_0002,CLI_0003,2500.5,Planned\n"
    " PRJ_0003 , CLI_0004 ,300,Completed\n"
    ",CLI_0005,100,Active\n"
    "PRJ_0005,CLI_0006,abc,Active\n"
    "PRJ_0006,CLI_0007,-5,OnHold\n"
    "PRJ_0007,CLI_0008,10,Cancelled\n"
)


def _questions(broken: bool = False) -> list[dict]:
    questions = [
        {
            "question_id": "Q01",
            "dimension": "enps",
            "scale_min": 0,
            "scale_max": 10,
            "prompt_text": "Recommend?",
        }
    ]
    questions += [
        {
            "question_id": f"Q{i:02d}",
            "dimension": f"driver_{i}",
            "scale_min": 1,
            "scale_max": 5,
            "prompt_text": f"Driver {i}?",
        }
        for i in range(2, 11)
    ]
    if broken:
        questions[-1] = {**questions[-1], "scale_min": 5, "scale_max": 1}
    return questions


def _prepare(spark, tmp_path: Path, broken_questions: bool = False) -> tuple[str, str]:
    landing, lakehouse = tmp_path / "landing", tmp_path / "lakehouse"
    (landing / "projects").mkdir(parents=True)
    (landing / "projects" / "projects.csv").write_text(PROJECTS_CSV, encoding="utf-8")
    (landing / "survey_questions").mkdir(parents=True)
    (landing / "survey_questions" / "survey_questions.json").write_text(
        json.dumps(_questions(broken_questions), indent=2), encoding="utf-8"
    )
    ingest_reference.run(spark, BATCH, str(landing), str(lakehouse))
    return str(landing), str(lakehouse)


def _load(spark, path: str):
    return spark.read.format("delta").load(path)


def test_projects_cleansed_quarantined_and_idempotent(spark, tmp_path: Path) -> None:
    _, root = _prepare(spark, tmp_path)

    for _ in range(2):
        counts = transform_reference.run(spark, BATCH, root, run_id="test")
    assert counts == {
        "silver_projects": 3,
        "quarantined_projects": 4,
        "silver_survey_questions": 10,
        "quarantined_survey_questions": 0,
    }

    projects = {
        r["project_id"]: (r["client_id"], r["budget_eur"], r["status"])
        for r in _load(spark, silver_io.silver_path(root, "silver_projects")).collect()
    }
    assert projects["PRJ_0003"] == ("CLI_0004", 300.0, "Completed")

    quarantine = _load(spark, silver_io.quarantine_path(root, "projects"))
    assert quarantine.count() == 4
    reasons = {r["budget_eur_raw"]: sorted(r["dq_reasons"]) for r in quarantine.collect()}
    assert reasons == {
        "100": ["missing_project_id"],
        "abc": ["invalid_budget_eur"],
        "-5": ["invalid_budget_eur"],
        "10": ["invalid_status"],
    }

    audit = _load(spark, silver_io.audit_path(root))
    ratio = audit.filter(
        "table_name = 'silver_projects' AND check_name LIKE 'quarantine_ratio%'"
    ).first()
    assert (ratio["status"], ratio["failed_count"], ratio["total_count"]) == ("WARN", 4, 7)


def test_wrong_number_of_valid_questions_fails_the_gate(spark, tmp_path: Path) -> None:
    _, root = _prepare(spark, tmp_path, broken_questions=True)

    with pytest.raises(DQGateFailedError, match="expected_question_count"):
        transform_reference.run(spark, BATCH, root, run_id="test")

    quarantine = _load(spark, silver_io.quarantine_path(root, "survey_questions"))
    assert [sorted(r["dq_reasons"]) for r in quarantine.collect()] == [["invalid_scale"]]
