"""Unit tests for shared Silver helpers (`silver_io`) and reusable DQ checks (`dq.checks`)."""

from __future__ import annotations

from datetime import date
from pathlib import Path

from pyspark.sql import functions as F

from dq.checks import (
    check_no_rows_matching,
    check_non_empty_partition,
    check_quarantine_ratio,
    check_scd2_no_overlaps,
    check_unique_key,
    check_zero_null_eur,
)
from spark_jobs.common import silver_io

MONDAY = "2026-01-05"
SATURDAY = "2026-01-03"
DQ_KW = {"run_id": "test", "batch_date": MONDAY, "layer": "silver", "table_name": "t"}


def test_parse_multi_format_date(spark) -> None:
    df = spark.createDataFrame(
        [("2026-01-02",), ("02.01.2026",), (" 03.01.2026 ",), ("2026/01/02",), (None,)],
        "raw string",
    )
    parsed = [
        r["d"] for r in df.select(silver_io.parse_multi_format_date("raw").alias("d")).collect()
    ]
    assert parsed == [date(2026, 1, 2), date(2026, 1, 2), date(2026, 1, 3), None, None]


def test_dq_reasons_split_and_deterministic_dedup(spark) -> None:
    df = spark.createDataFrame(
        [
            ("TS1", 8.0, "PRJ_1", None),
            ("TS1", 7.5, "PRJ_1", None),
            ("TS2", None, "PRJ_1", None),
            ("TS3", 30.0, None, None),
            ("TS4", 4.0, "PRJ_2", "garbage line"),
        ],
        "ts_id string, hours double, project_id string, _corrupt_record string",
    )
    evaluated = silver_io.with_dq_reasons(
        df,
        [
            (F.col("project_id").isNull(), "missing_project_id"),
            (F.col("hours").isNull() | (F.col("hours") <= 0), "hours_missing_or_non_positive"),
            (F.col("hours") > 24, "hours_over_24"),
        ],
    )
    valid, quarantine = silver_io.split_valid_quarantine(evaluated)

    reasons = {r["ts_id"]: sorted(r["dq_reasons"]) for r in quarantine.collect()}
    assert reasons == {
        "TS2": ["hours_missing_or_non_positive"],
        "TS3": ["hours_over_24", "missing_project_id"],
        "TS4": ["corrupt_record"],
    }
    assert "dq_reasons" not in valid.columns
    assert "_corrupt_record" not in valid.columns

    deduped = silver_io.deduplicate(valid, ["ts_id"], [F.col("hours").asc()])
    assert [(r["ts_id"], r["hours"]) for r in deduped.collect()] == [("TS1", 7.5)]


def test_write_batch_partition_is_idempotent_and_empty_df_clears(spark, tmp_path: Path) -> None:
    path = str(tmp_path / "table")

    def rows(day: str, n: int):
        return spark.createDataFrame(
            [(f"id{i}", date.fromisoformat(day)) for i in range(n)],
            "id string, _batch_date date",
        )

    silver_io.write_batch_partition(rows("2026-01-01", 2), path, "2026-01-01")
    silver_io.write_batch_partition(rows("2026-01-02", 3), path, "2026-01-02")
    silver_io.write_batch_partition(rows("2026-01-01", 2), path, "2026-01-01")
    assert spark.read.format("delta").load(path).count() == 5

    silver_io.write_batch_partition(rows("2026-01-01", 0), path, "2026-01-01")
    remaining = {r["_batch_date"] for r in spark.read.format("delta").load(path).collect()}
    assert remaining == {date(2026, 1, 2)}


def test_convert_to_eur_uses_daily_rate_and_eur_identity(spark, tmp_path: Path) -> None:
    root = str(tmp_path / "lakehouse")
    fx = spark.createDataFrame(
        [
            (date(2026, 1, 3), "USD", "EUR", 0.9),
            (date(2026, 1, 3), "CZK", "EUR", 0.04),
            (date(2026, 1, 3), "EUR", "USD", 1.1),
        ],
        "rate_date date, currency_from string, currency_to string, rate double",
    )
    silver_io.write_full_table(fx, silver_io.silver_path(root, silver_io.FX_TABLE))

    df = spark.createDataFrame(
        [
            ("a", date(2026, 1, 3), "EUR", 100.0),
            ("b", date(2026, 1, 3), "USD", -50.0),
            ("c", date(2026, 1, 3), "CZK", 1000.0),
            ("d", date(2026, 1, 4), "USD", 10.0),
        ],
        "id string, d date, ccy string, amount double",
    )
    converted = silver_io.convert_to_eur(
        spark, df, date_col="d", currency_col="ccy", amount_col="amount", lakehouse_root=root
    )
    amounts = {r["id"]: r["amount_eur"] for r in converted.collect()}
    assert amounts == {"a": 100.0, "b": -45.0, "c": 40.0, "d": None}


def test_unique_key_null_eur_and_generic_check(spark) -> None:
    df = spark.createDataFrame(
        [("A", 1.0), ("A", 2.0), ("B", None), ("C", 3.0)], "k string, eur double"
    )
    unique = check_unique_key(df, ["k"], **DQ_KW)
    assert (unique.check_name, unique.status, unique.failed_count, unique.total_count) == (
        "unique_k",
        "FAIL",
        1,
        4,
    )
    nulls = check_zero_null_eur(df, "eur", **DQ_KW)
    assert (nulls.status, nulls.failed_count) == ("FAIL", 1)
    generic = check_no_rows_matching(df, "k = 'C'", "no_c_rows", severity="WARN", **DQ_KW)
    assert (generic.status, generic.failed_count) == ("WARN", 1)


def test_scd2_no_overlaps(spark) -> None:
    schema = "emp_id string, valid_from date, valid_to date"
    ok = spark.createDataFrame(
        [
            ("E1", date(2026, 1, 1), date(2026, 1, 9)),
            ("E1", date(2026, 1, 10), date(9999, 12, 31)),
            ("E2", date(2026, 1, 1), date(9999, 12, 31)),
        ],
        schema,
    )
    overlapping = spark.createDataFrame(
        [
            ("E1", date(2026, 1, 1), date(2026, 1, 10)),
            ("E1", date(2026, 1, 10), date(9999, 12, 31)),
        ],
        schema,
    )
    assert check_scd2_no_overlaps(ok, **DQ_KW).status == "PASS"
    result = check_scd2_no_overlaps(overlapping, **DQ_KW)
    assert (result.status, result.failed_count) == ("FAIL", 1)


def test_non_empty_partition_weekend_and_quarantine_ratio(spark) -> None:
    empty = spark.createDataFrame([], "id string, _batch_date date")
    on_saturday = {**DQ_KW, "batch_date": SATURDAY}
    assert (
        check_non_empty_partition(empty, allow_weekends_empty=True, **on_saturday).status == "PASS"
    )
    assert check_non_empty_partition(empty, allow_weekends_empty=True, **DQ_KW).status == "FAIL"

    low = check_quarantine_ratio(95, 5, run_id="t", batch_date=MONDAY, table_name="t")
    assert low.status == "PASS"
    high = check_quarantine_ratio(90, 10, run_id="t", batch_date=MONDAY, table_name="t")
    assert (high.status, high.failed_count, high.total_count) == ("WARN", 10, 100)
