"""Unit tests for `silver_invoices` & `silver_expenses`: dates, orphans, credit notes, FX, dedup."""

from __future__ import annotations

from datetime import date, datetime
from pathlib import Path

import pytest

from dq.framework import DQGateFailedError
from spark_jobs.common import silver_io
from spark_jobs.silver import transform_invoices_expenses as tie

DAY = "2026-01-03"  # Saturday -> uses (forward-filled) Silver FX rates
BATCH = date.fromisoformat(DAY)
META = (None, BATCH, datetime(2026, 1, 3), "file:///landing/part-000")

BRONZE_INVOICES_SCHEMA = (
    "inv_id string, client_id string, project_id string, amount double, currency string, "
    "issued_at string, paid_at string, "
    "_corrupt_record string, _batch_date date, _ingested_at timestamp, _source_file string"
)
BRONZE_EXPENSES_SCHEMA = (
    "exp_id string, department string, category string, amount string, currency string, "
    "expense_date string, "
    "_corrupt_record string, _batch_date date, _ingested_at timestamp, _source_file string"
)

INVOICES = [
    ("INV-1", "CLI_1", "PRJ_0001", 1000.0, "EUR", DAY, None),
    ("INV-2", "CLI_1", "PRJ_0002", -200.0, "USD", "03.01.2026", "10.01.2026"),
    ("INV-3", "CLI_1", "PRJ_ORPHAN_1", 50.0, "EUR", DAY, None),
    ("INV-4", "CLI_1", "PRJ_0001", 10.0, "GBP", DAY, None),
    ("INV-5", "CLI_1", "PRJ_0001", 10.0, "EUR", "2026/01/03", None),
    ("INV-6", "CLI_1", "PRJ_0001", 10.0, "CZK", DAY, "2026-01-01"),
]
EXPENSES = [
    ("EXP-1", "Data", "Training", "100.0", "CZK", DAY),
    ("EXP-1", "Data", "Training", "100.0", "CZK", DAY),
    ("EXP-2", "Data", "Hardware", "55.0", "USD", DAY),
    ("EXP-2", "Data", "Hardware", "50.0", "USD", DAY),
    ("EXP-3", "Data", "Coffee", "5", "EUR", DAY),
    ("EXP-4", "Data", "Training", "-3", "EUR", DAY),
]


def _setup(spark, root: str, fx_pairs: dict[str, float]) -> None:
    fx = spark.createDataFrame(
        [(BATCH, ccy, "EUR", rate) for ccy, rate in fx_pairs.items()],
        "rate_date date, currency_from string, currency_to string, rate double",
    )
    silver_io.write_full_table(fx, silver_io.silver_path(root, silver_io.FX_TABLE))
    projects = spark.createDataFrame(
        [("PRJ_0001", "CLI_1", 1000.0, "Active"), ("PRJ_0002", "CLI_1", 500.0, "Active")],
        "project_id string, client_id string, budget_eur double, status string",
    )
    silver_io.write_full_table(projects, silver_io.silver_path(root, "silver_projects"))
    for table, rows, schema in (
        ("invoices", INVOICES, BRONZE_INVOICES_SCHEMA),
        ("expenses", EXPENSES, BRONZE_EXPENSES_SCHEMA),
    ):
        df = spark.createDataFrame([(*row, *META) for row in rows], schema)
        silver_io.write_batch_partition(df, silver_io.bronze_path(root, table), DAY)


def _load(spark, path: str):
    return spark.read.format("delta").load(path)


def _reasons(spark, root: str, table: str) -> list[list[str]]:
    rows = _load(spark, silver_io.quarantine_path(root, table)).collect()
    return sorted(sorted(r["dq_reasons"]) for r in rows)


def test_invoices_and_expenses_cleansed_converted_and_idempotent(spark, tmp_path: Path) -> None:
    root = str(tmp_path / "lakehouse")
    _setup(spark, root, {"USD": 0.9, "CZK": 0.04})

    for _ in range(2):
        counts = tie.run(spark, DAY, root, run_id="test")
    assert counts == {
        "silver_invoices": 2,
        "quarantined_invoices": 4,
        "silver_expenses": 2,
        "quarantined_expenses": 4,
    }

    invoices_df = _load(spark, silver_io.silver_path(root, "silver_invoices"))
    invoices = {r["inv_id"]: r for r in invoices_df.collect()}
    credit = invoices["INV-2"]
    assert (credit["issued_date"], credit["paid_date"]) == (BATCH, date(2026, 1, 10))
    assert (credit["is_credit_note"], credit["amount_eur"], credit["net_amount_eur"]) == (
        True,
        -180.0,
        -180.0,
    )
    assert (invoices["INV-1"]["is_paid"], invoices["INV-1"]["amount_eur"]) == (False, 1000.0)
    assert _reasons(spark, root, "invoices") == [
        ["invalid_currency"],
        ["invalid_issued_date"],
        ["orphan_project_id"],
        ["paid_before_issued"],
    ]

    expenses = {
        r["exp_id"]: (r["amount"], r["amount_eur"])
        for r in _load(spark, silver_io.silver_path(root, "silver_expenses")).collect()
    }
    assert expenses == {"EXP-1": (100.0, 4.0), "EXP-2": (50.0, 45.0)}  # lowest amount wins
    assert _reasons(spark, root, "expenses") == [
        ["duplicate_exp_id"],
        ["duplicate_exp_id"],
        ["invalid_amount"],
        ["invalid_category"],
    ]


def test_missing_fx_rate_fails_the_hard_gate(spark, tmp_path: Path) -> None:
    root = str(tmp_path / "lakehouse")
    _setup(spark, root, {"CZK": 0.04})  # no USD -> NULL amount_eur

    with pytest.raises(DQGateFailedError, match="amount_eur"):
        tie.run(spark, DAY, root, run_id="test")
