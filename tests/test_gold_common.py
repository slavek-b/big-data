from __future__ import annotations

import pytest
from pyspark.sql import functions as F

from dq.checks import check_expected_schema, check_non_empty_table, check_not_null_columns
from dq.framework import DQGateFailedError
from spark_jobs.common import gold_io

COMMON = {"run_id": "t", "batch_date": "2026-01-05", "layer": "gold", "table_name": "gold_test"}
SCHEMA = {"project_id": "string", "year_month": "string", "net_revenue_eur": "double"}


def _mart(spark):
    return spark.createDataFrame(
        [("P1", "2026-01", 100.0), ("P2", "2026-01", 0.0)],
        "project_id string, year_month string, net_revenue_eur double",
    )


def test_schema_null_and_empty_checks(spark) -> None:
    df = _mart(spark)
    assert check_expected_schema(df, SCHEMA, **COMMON).status == "PASS"

    wrong_type = df.withColumn("net_revenue_eur", F.col("net_revenue_eur").cast("string"))
    assert check_expected_schema(wrong_type, SCHEMA, **COMMON).failed_count == 1

    with_null = df.union(spark.createDataFrame([(None, "2026-01", 1.0)], df.schema))
    result = check_not_null_columns(with_null, ["project_id", "year_month"], **COMMON)
    assert (result.status, result.failed_count) == ("FAIL", 1)

    assert check_non_empty_table(df.limit(0), **COMMON).status == "FAIL"


def test_safe_ratio_pct_returns_null_for_zero_denominator(spark) -> None:
    pct = gold_io.safe_ratio_pct(F.lit(50.0), F.col("net_revenue_eur")).alias("pct")
    assert [row.pct for row in _mart(spark).select(pct).collect()] == [50.0, None]


def test_publish_is_idempotent_and_keeps_last_valid_version(spark, tmp_path) -> None:
    root = str(tmp_path / "lakehouse")
    kwargs = {
        "table": "gold_test",
        "grain": ["project_id", "year_month"],
        "schema": SCHEMA,
        "batch_date": "2026-01-05",
        "run_id": "t",
        "lakehouse_root": root,
    }
    path = gold_io.gold_path(root, "gold_test")

    assert gold_io.publish_gold_table(spark, _mart(spark), **kwargs) == 2
    assert gold_io.publish_gold_table(spark, _mart(spark), **kwargs) == 2
    assert spark.read.format("delta").load(path).count() == 2

    with pytest.raises(DQGateFailedError):
        gold_io.publish_gold_table(spark, _mart(spark).union(_mart(spark)), **kwargs)
    assert spark.read.format("delta").load(path).count() == 2  # duplicate grain never published
