"""Unit tests for `silver_timesheets`: validation, point-in-time zombie check, dedup."""

from __future__ import annotations

from datetime import date, datetime
from pathlib import Path

import pytest

from spark_jobs.common import silver_io
from spark_jobs.silver import transform_timesheets

DAY = "2026-01-05"  # Monday
BATCH = date.fromisoformat(DAY)
SUNDAY = date(2026, 1, 4)
OPEN_END = date(9999, 12, 31)

BRONZE_TS_SCHEMA = (
    "ts_id string, emp_id string, project_id string, work_date date, hours double, "
    "_batch_date date, _ingested_at timestamp, _source_file string"
)
TIMESHEETS = [
    ("TS-1", "E1", "PRJ_1", BATCH, 8.0),
    ("TS-2", "E1", "PRJ_1", BATCH, 2.25),
    ("TS-2", "E1", "PRJ_1", BATCH, 1.75),  # near-duplicate: lower hours wins
    ("TS-3", "E1", "PRJ_1", BATCH, -1.0),
    ("TS-3", "E1", "PRJ_1", BATCH, 3.0),  # valid copy wins over invalid one
    ("TS-4", "E1", None, BATCH, 4.0),
    ("TS-5", "E1", "PRJ_1", BATCH, 25.0),
    ("TS-6", "E2", "PRJ_1", BATCH, 4.0),  # E2 terminated on 2026-01-05 -> zombie
    ("TS-7", "E9", "PRJ_1", BATCH, 4.0),
    ("TS-8", "E1", "PRJ_X", BATCH, 4.0),
    ("TS-9", "E2", "PRJ_1", SUNDAY, 6.0),  # day before termination -> valid
]


def _setup(spark, root: str, with_scd2: bool = True) -> None:
    rows = [(*r, BATCH, datetime(2026, 1, 5), "file:///timesheets/part-000") for r in TIMESHEETS]
    bronze = spark.createDataFrame(rows, BRONZE_TS_SCHEMA)
    silver_io.write_batch_partition(bronze, silver_io.bronze_path(root, "timesheets"), DAY)

    projects = spark.createDataFrame([("PRJ_1",)], "project_id string")
    silver_io.write_full_table(projects, silver_io.silver_path(root, "silver_projects"))

    if with_scd2:
        scd2 = spark.createDataFrame(
            [
                ("E1", date(2026, 1, 1), OPEN_END, None),
                ("E2", date(2026, 1, 1), SUNDAY, None),
                ("E2", BATCH, OPEN_END, BATCH),
            ],
            "emp_id string, valid_from date, valid_to date, termination_date date",
        )
        silver_io.write_full_table(scd2, silver_io.silver_path(root, "silver_employees_scd2"))


def test_timesheets_validation_dedup_and_zombies(spark, tmp_path: Path) -> None:
    root = str(tmp_path / "lakehouse")
    _setup(spark, root)

    for _ in range(2):
        counts = transform_timesheets.run(spark, DAY, root, run_id="test")
    assert counts == {"silver_timesheets": 4, "quarantined_timesheets": 7}

    silver = spark.read.format("delta").load(silver_io.silver_path(root, "silver_timesheets"))
    rows = {r["ts_id"]: (r["hours"], r["is_weekend"]) for r in silver.collect()}
    assert rows == {
        "TS-1": (8.0, False),
        "TS-2": (1.75, False),
        "TS-3": (3.0, False),
        "TS-9": (6.0, True),
    }

    quarantine = spark.read.format("delta").load(silver_io.quarantine_path(root, "timesheets"))
    reasons = sorted(sorted(r["dq_reasons"]) for r in quarantine.collect())
    assert reasons == [
        ["duplicate_ts_id"],
        ["duplicate_ts_id", "hours_non_positive"],
        ["hours_over_24"],
        ["missing_project_id"],
        ["post_termination"],
        ["unknown_emp_id"],
        ["unknown_project_id"],
    ]

    audit = spark.read.format("delta").load(silver_io.audit_path(root))
    zombie = audit.filter("check_name = 'zombie_timesheet_count'").first()
    assert (zombie["status"], zombie["failed_count"]) == ("WARN", 1)


def test_missing_scd2_dimension_is_reported(spark, tmp_path: Path) -> None:
    root = str(tmp_path / "lakehouse")
    _setup(spark, root, with_scd2=False)

    with pytest.raises(FileNotFoundError, match="transform_employees_scd2"):
        transform_timesheets.run(spark, DAY, root, run_id="test")
