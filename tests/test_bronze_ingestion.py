"""Unit tests for Bronze ingestion: metadata, raw preservation, weekend FX and idempotency."""

from __future__ import annotations

import json
import shutil
from datetime import date
from pathlib import Path

import pytest
from pyspark.sql import functions as F

from spark_jobs.bronze import ingest_crm_surveys, ingest_finance, ingest_hr, ingest_reference
from spark_jobs.common.spark_session import join_path

META_COLS = {"_batch_date", "_ingested_at", "_source_file"}

EMPLOYEES_HEADER = (
    "emp_id,full_name,department,role,seniority_level,hourly_rate_eur,hire_date,"
    "last_promotion_date,work_mode,distance_km,manager_id,is_active,termination_date,"
    "churn_type,snapshot_date"
)


def _write(path: Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(content, encoding="utf-8")


def _daily(landing: Path, dataset: str, day: str, ext: str) -> Path:
    return landing / dataset / f"date={day}" / f"part-000.{ext}"


def _jsonl(rows: list[dict]) -> str:
    return "\n".join(json.dumps(row) for row in rows) + "\n"


def _bronze(spark, lakehouse: Path, table: str):
    return spark.read.format("delta").load(join_path(str(lakehouse), "bronze", table))


def _counts_per_day(df) -> dict[str, int]:
    return {
        row["_batch_date"].isoformat(): row["count"]
        for row in df.groupBy("_batch_date").count().collect()
    }


def _write_timesheets(spark, landing: Path, day: str, rows: list[tuple]) -> None:
    tmp_dir = landing / "_tmp_parquet"
    df = spark.createDataFrame(rows, ingest_hr.TIMESHEETS_RAW_SCHEMA)
    df.coalesce(1).write.mode("overwrite").parquet(str(tmp_dir))
    target = _daily(landing, "timesheets", day, "parquet")
    target.parent.mkdir(parents=True, exist_ok=True)
    shutil.move(str(next(tmp_dir.glob("part-*.parquet"))), str(target))
    shutil.rmtree(tmp_dir)


def test_reference_full_load_is_idempotent(spark, tmp_path: Path) -> None:
    landing, lakehouse = tmp_path / "landing", tmp_path / "lakehouse"
    _write(
        landing / "projects" / "projects.csv",
        "project_id,client_id,budget_eur,status\n"
        "PRJ_0001,CLI_0002,1000.0,Active\n"
        "PRJ_0002,CLI_0003,2500.5,Planned\n",
    )
    questions = [
        {
            "question_id": "Q01",
            "dimension": "enps",
            "scale_min": 0,
            "scale_max": 10,
            "prompt_text": "Recommend?",
        },
        {
            "question_id": "Q02",
            "dimension": "work_life_balance",
            "scale_min": 1,
            "scale_max": 5,
            "prompt_text": "Balance?",
        },
    ]
    _write(landing / "survey_questions" / "survey_questions.json", json.dumps(questions, indent=2))

    for _ in range(2):
        counts = ingest_reference.run(spark, "2026-01-01", str(landing), str(lakehouse))

    assert counts == {"projects": 2, "survey_questions": 2}
    projects = _bronze(spark, lakehouse, "projects")
    assert projects.count() == 2
    assert META_COLS.issubset(projects.columns)
    assert projects.filter(F.col("_corrupt_record").isNotNull()).count() == 0
    q01 = _bronze(spark, lakehouse, "survey_questions").filter("question_id = 'Q01'").first()
    assert (q01["scale_min"], q01["scale_max"]) == (0, 10)


def test_hr_rerun_replaces_only_target_batch_date(spark, tmp_path: Path) -> None:
    landing, lakehouse = tmp_path / "landing", tmp_path / "lakehouse"
    for day, n in (("2026-01-01", 2), ("2026-01-02", 3)):
        rows = [
            f"EMP_{i:04d},Name {i},Data,Engineer,Mid,50.0,2024-01-01,,Remote,5.0,,true,,,{day}"
            for i in range(1, n + 1)
        ]
        _write(
            _daily(landing, "employees", day, "csv"), "\n".join([EMPLOYEES_HEADER, *rows]) + "\n"
        )
        _write_timesheets(
            spark,
            landing,
            day,
            [
                (
                    f"TS-{day}-{i}",
                    f"EMP_{i:04d}",
                    None if i == 1 else "PRJ_0001",
                    date.fromisoformat(day),
                    8.0,
                )
                for i in range(1, n + 1)
            ],
        )

    ingest_hr.run(spark, "2026-01-01", str(landing), str(lakehouse))
    ingest_hr.run(spark, "2026-01-02", str(landing), str(lakehouse))
    ingest_hr.run(spark, "2026-01-01", str(landing), str(lakehouse))  # re-run must not duplicate

    employees = _bronze(spark, lakehouse, "employees")
    assert _counts_per_day(employees) == {"2026-01-01": 2, "2026-01-02": 3}
    assert META_COLS.issubset(employees.columns)

    timesheets = _bronze(spark, lakehouse, "timesheets")
    assert _counts_per_day(timesheets) == {"2026-01-01": 2, "2026-01-02": 3}
    # Bronze keeps anomalies untouched (NULL project_id is quarantined later in Silver).
    assert timesheets.filter("project_id IS NULL").count() == 2

    with pytest.raises(FileNotFoundError):
        ingest_hr.run(spark, "2026-01-03", str(landing), str(lakehouse))


def _write_finance_day(landing: Path, day: str, with_fx: bool) -> None:
    invoices = [
        {
            "inv_id": f"INV-{day}-1",
            "client_id": "CLI_0002",
            "project_id": "PRJ_0001",
            "amount": 100.0,
            "currency": "EUR",
            "issued_at": "03.01.2026",
            "paid_at": None,
        },
        {
            "inv_id": f"INV-{day}-2",
            "client_id": "CLI_0002",
            "project_id": "PRJ_ORPHAN_1",
            "amount": -50.0,
            "currency": "USD",
            "issued_at": day,
            "paid_at": "2026-01-10",
        },
    ]
    _write(_daily(landing, "invoices", day, "jsonl"), _jsonl(invoices))
    _write(
        _daily(landing, "expenses", day, "csv"),
        "exp_id,department,category,amount,currency,expense_date\n"
        f"EXP-1,Data,Training,10.5,CZK,{day}\n"
        f"EXP-1,Data,Training,10.5,CZK,{day}\n",
    )
    if with_fx:
        fx = [
            {"rate_date": day, "currency_from": "EUR", "currency_to": "USD", "rate": 1.08},
            {"rate_date": day, "currency_from": "USD", "currency_to": "EUR", "rate": 0.92},
        ]
        _write(_daily(landing, "fx_rates", day, "json"), json.dumps(fx, indent=2))


def test_finance_skips_weekend_fx_and_keeps_raw_strings(spark, tmp_path: Path) -> None:
    landing, lakehouse = tmp_path / "landing", tmp_path / "lakehouse"
    friday, saturday = "2026-01-02", "2026-01-03"
    _write_finance_day(landing, friday, with_fx=True)
    _write_finance_day(landing, saturday, with_fx=False)

    assert ingest_finance.run(spark, friday, str(landing), str(lakehouse)) == {
        "fx_rates": 2,
        "invoices": 2,
        "expenses": 2,
    }
    for _ in range(2):
        counts = ingest_finance.run(spark, saturday, str(landing), str(lakehouse))
    assert counts == {"fx_rates": 0, "invoices": 2, "expenses": 2}

    assert _counts_per_day(_bronze(spark, lakehouse, "fx_rates")) == {friday: 2}

    invoices = _bronze(spark, lakehouse, "invoices")
    assert _counts_per_day(invoices) == {friday: 2, saturday: 2}
    assert {r["issued_at"] for r in invoices.collect()} == {"03.01.2026", friday, saturday}
    assert invoices.filter("amount < 0").count() == 2  # credit notes retained
    assert invoices.filter("paid_at IS NULL").count() == 2  # open invoices retained

    # Exact duplicates are NOT removed in Bronze.
    assert _bronze(spark, lakehouse, "expenses").filter(f"_batch_date = '{friday}'").count() == 2


def test_crm_payload_and_survey_answers_kept_as_raw_json(spark, tmp_path: Path) -> None:
    landing, lakehouse = tmp_path / "landing", tmp_path / "lakehouse"
    no_survey_day, wave_day = "2026-01-01", "2026-01-09"
    for day in (no_survey_day, wave_day):
        events = [
            {
                "event_id": f"EVT-{day}-1",
                "client_id": "VIP_CORP_001",
                "event_type": "api_call",
                "timestamp": f"{day}T00:01:00Z",
                "payload": {"endpoint": "/v1/metrics", "status_code": 200, "latency_ms": 123},
            },
            {
                "event_id": f"EVT-{day}-2",
                "client_id": "CLI_0002",
                "event_type": "support_ticket",
                "timestamp": f"{day}T00:02:00Z",
                "payload": {"ticket_id": "TCK-1", "severity": "critical"},
            },
        ]
        _write(_daily(landing, "crm_events", day, "jsonl"), _jsonl(events))

    survey = {
        "survey_id": "SRV-1",
        "emp_id": "EMP_0001",
        "submitted_at": f"{wave_day}T08:00:00Z",
        "enps_score": 11,
        "overall_comment": "ok",
        "answers": [
            {
                "question_id": "Q01",
                "dimension": "enps",
                "numeric_score": 11,
                "written_answer": None,
            },
            {
                "question_id": "Q02",
                "dimension": "work_life_balance",
                "numeric_score": 4,
                "written_answer": "fine",
            },
        ],
    }
    _write(_daily(landing, "employee_surveys", wave_day, "jsonl"), _jsonl([survey, survey]))

    assert ingest_crm_surveys.run(spark, no_survey_day, str(landing), str(lakehouse)) == {
        "crm_events": 2,
        "employee_surveys": 0,
    }
    assert ingest_crm_surveys.run(spark, wave_day, str(landing), str(lakehouse)) == {
        "crm_events": 2,
        "employee_surveys": 2,
    }

    crm = _bronze(spark, lakehouse, "crm_events").filter(f"_batch_date = '{wave_day}'")
    payloads = {r["event_id"]: json.loads(r["payload"]) for r in crm.collect()}
    assert payloads[f"EVT-{wave_day}-1"]["latency_ms"] == 123
    assert payloads[f"EVT-{wave_day}-2"]["severity"] == "critical"

    surveys = _bronze(spark, lakehouse, "employee_surveys")
    assert surveys.count() == 2  # duplicate survey_id kept in Bronze
    answers = json.loads(surveys.first()["answers"])
    assert len(answers) == 2 and answers[0]["numeric_score"] == 11
    assert answers[0]["written_answer"] is None
