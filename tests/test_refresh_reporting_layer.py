"""Unit tests for the `refresh_reporting_layer` verification task."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from spark_jobs import refresh_reporting_layer as refresh
from spark_jobs.common import silver_io

DAY = "2026-07-19"


def _write(spark, path: str, rows: int) -> None:
    df = spark.range(rows).withColumnRenamed("id", "value")
    silver_io.write_full_table(df, path)


def test_missing_or_empty_table_fails(spark, tmp_path: Path) -> None:
    root = str(tmp_path / "lakehouse")
    paths = list(refresh.table_paths(root).values())
    for path in paths[1:]:
        _write(spark, path, 2)
    _write(spark, paths[0], 0)
    with pytest.raises(refresh.ReportingRefreshError, match="empty"):
        refresh.run(spark, DAY, root, run_id="t")
    assert not (Path(root) / refresh.MARKER).exists()


def test_marker_lists_every_reporting_table(spark, tmp_path: Path) -> None:
    root = str(tmp_path / "lakehouse")
    for path in refresh.table_paths(root).values():
        _write(spark, path, 3)
    refresh.run(spark, DAY, root, run_id="airflow-run")

    marker = json.loads((Path(root) / refresh.MARKER).read_text(encoding="utf-8"))
    assert (marker["batch_date"], marker["run_id"]) == (DAY, "airflow-run")
    assert set(marker["tables"]) == set(refresh.table_paths(root))
    assert marker["tables"]["dq_audit_results"] == {"delta_version": 0, "rows": 3}
