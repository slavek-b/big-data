"""Unit tests for `silver_employees_scd2`: versioning, closed intervals, quarantine."""

from __future__ import annotations

from datetime import date, datetime
from pathlib import Path

from spark_jobs.common import silver_io
from spark_jobs.silver import transform_employees_scd2 as scd2

D1, D2, D3 = "2026-01-01", "2026-01-02", "2026-01-03"
OPEN_END = date(9999, 12, 31)
BRONZE_EMP_SCHEMA = (
    ", ".join(f"{c} string" for c in scd2.RAW_COLUMNS)
    + ", _corrupt_record string, _batch_date date, _ingested_at timestamp, _source_file string"
)


def _emp(emp_id, day, *, dept="Data", rate="50.0", active="true", term=None, churn=None):
    return (
        emp_id,
        f"Name {emp_id}",
        dept,
        "Engineer",
        "Mid",
        rate,
        "2024-01-01",
        None,
        "Remote",
        "5.0",
        None,
        active,
        term,
        churn,
        day,
    )


def _write_snapshot(spark, root: str, day: str, rows: list[tuple]) -> None:
    full = [
        (
            *row,
            None,
            date.fromisoformat(day),
            datetime(2026, 1, 1),
            f"file:///landing/employees/date={day}/part-000.csv",
        )
        for row in rows
    ]
    df = spark.createDataFrame(full, BRONZE_EMP_SCHEMA)
    silver_io.write_batch_partition(df, silver_io.bronze_path(root, "employees"), day)


def _versions(spark, root: str) -> set[tuple]:
    df = spark.read.format("delta").load(silver_io.silver_path(root, "silver_employees_scd2"))
    return {
        (
            r["emp_id"],
            r["valid_from"].isoformat(),
            r["valid_to"],
            r["is_current"],
            r["hourly_rate_eur"],
            r["is_active"],
        )
        for r in df.collect()
    }


def _three_days(spark, root: str) -> None:
    _write_snapshot(spark, root, D1, [_emp("E1", D1), _emp("E2", D1), _emp("E3", D1)])
    _write_snapshot(spark, root, D2, [_emp("E1", D2, rate="55.0"), _emp("E2", D2), _emp("E3", D2)])
    _write_snapshot(
        spark,
        root,
        D3,
        [
            _emp("E1", D3, rate="55.0"),
            _emp("E2", D3, active="false", term=D3, churn="voluntary"),
            _emp("E3", D3),
        ],
    )


def test_versions_intervals_idempotency_and_order_independence(spark, tmp_path: Path) -> None:
    root = str(tmp_path / "sequential")
    _three_days(spark, root)
    for day in (D1, D2, D3, D3):
        counts = scd2.run(spark, day, root, run_id=f"test-{day}")
    assert counts == {"silver_employees_scd2": 5, "employees": 3, "quarantined": 0}

    expected = {
        ("E1", D1, date(2026, 1, 1), False, 50.0, True),
        ("E1", D2, OPEN_END, True, 55.0, True),
        ("E2", D1, date(2026, 1, 2), False, 50.0, True),
        ("E2", D3, OPEN_END, True, 50.0, False),
        ("E3", D1, OPEN_END, True, 50.0, True),
    }
    assert _versions(spark, root) == expected

    # Running only the last day rebuilds exactly the same history.
    root_last_only = str(tmp_path / "last_only")
    _three_days(spark, root_last_only)
    scd2.run(spark, D3, root_last_only, run_id="test")
    assert _versions(spark, root_last_only) == expected


def test_invalid_snapshot_rows_are_quarantined(spark, tmp_path: Path) -> None:
    root = str(tmp_path / "lakehouse")
    _write_snapshot(
        spark,
        root,
        D1,
        [
            _emp("E1", D1),
            _emp("", D1),
            _emp("E3", D1, rate="abc"),
            _emp("E4", D1, active="maybe"),
            _emp("E5", D1, dept="Marketing"),
        ],
    )
    counts = scd2.run(spark, D1, root, run_id="test")
    assert counts == {"silver_employees_scd2": 1, "employees": 1, "quarantined": 4}

    quarantine = spark.read.format("delta").load(silver_io.quarantine_path(root, "employees"))
    reasons = sorted(sorted(r["dq_reasons"]) for r in quarantine.collect())
    assert reasons == [
        ["invalid_department"],
        ["invalid_hourly_rate"],
        ["invalid_is_active"],
        ["missing_emp_id"],
    ]


def test_change_back_to_previous_value_creates_new_version(spark, tmp_path: Path) -> None:
    root = str(tmp_path / "lakehouse")
    _write_snapshot(spark, root, D1, [_emp("E1", D1, dept="Data")])
    _write_snapshot(spark, root, D2, [_emp("E1", D2, dept="Sales")])
    _write_snapshot(spark, root, D3, [_emp("E1", D3, dept="Data")])
    scd2.run(spark, D3, root, run_id="test")

    df = spark.read.format("delta").load(silver_io.silver_path(root, "silver_employees_scd2"))
    history = [
        (r["version_number"], r["department"], r["valid_from"].isoformat())
        for r in df.orderBy("version_number").collect()
    ]
    assert history == [(1, "Data", D1), (2, "Sales", D2), (3, "Data", D3)]


def test_rerunning_an_older_batch_keeps_full_history(spark, tmp_path: Path) -> None:
    root = str(tmp_path / "lakehouse")
    _three_days(spark, root)
    scd2.run(spark, D3, root, run_id="latest")
    full_history = _versions(spark, root)

    scd2.run(spark, D1, root, run_id="rerun-old-day")
    assert _versions(spark, root) == full_history
