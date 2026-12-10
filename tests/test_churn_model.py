"""Unit tests for the bonus churn model (Spark MLlib, stratified out-of-fold evaluation)."""

from __future__ import annotations

import random
from pathlib import Path

from pyspark.sql import functions as F

from spark_jobs.common import gold_io, silver_io
from spark_jobs.ml import train_churn_model as ml


def _features(spark, root: str, rows: int = 240) -> None:
    """Synthetic population where underpaid employees (low compa_ratio) leave."""
    rng = random.Random(7)
    records = []
    for i in range(rows):
        compa = rng.uniform(0.7, 1.3)
        responded = i % 4 != 0
        survey = [float(rng.randint(1, 5)) if responded else None for _ in ml.SURVEY]
        numeric = [
            rng.uniform(1, 50),
            compa,
            rng.uniform(0, 8),
            rng.uniform(0, 60),
            float(rng.randint(5, 15)),
            rng.uniform(6, 9),
            float(rng.randint(0, 2)),
            float(responded),
        ]
        label = float(compa < 0.85)
        records.append(
            (
                f"E{i:03d}",
                rng.choice(["Data", "Sales"]),
                "Senior",
                "Remote",
                *numeric,
                *survey,
                label,
            )
        )
    columns = ["emp_id", *ml.CATEGORICAL, *ml.NUMERIC, *ml.SURVEY, ml.LABEL]
    schema = ", ".join(
        f"{c} string" if c in ("emp_id", *ml.CATEGORICAL) else f"{c} double" for c in columns
    )
    df = spark.createDataFrame(records, schema).withColumn(ml.LABEL, F.col(ml.LABEL).cast("int"))
    silver_io.write_full_table(df, gold_io.gold_path(root, ml.FEATURES_TABLE))


def test_folds_are_stratified_and_deterministic(spark) -> None:
    rows = [(f"E{i}", float(i < 9)) for i in range(30)]
    df = spark.createDataFrame(rows, "emp_id string, label double")
    first = {r.emp_id: r.fold for r in ml.assign_folds(df, 3).collect()}
    assert first == {r.emp_id: r.fold for r in ml.assign_folds(df, 3).collect()}
    positives = ml.assign_folds(df, 3).where("label = 1").groupBy("fold").count().collect()
    assert sorted(r["count"] for r in positives) == [3, 3, 3]


def test_model_finds_the_planted_signal(spark, tmp_path: Path) -> None:
    root = str(tmp_path / "lakehouse")
    _features(spark, root)
    results = ml.run(spark, "2026-07-19", root, folds=3)

    assert results["logistic_regression"]["roc_auc"] > 0.9
    importance = spark.read.format("delta").load(gold_io.gold_path(root, ml.IMPORTANCE_TABLE))
    top = importance.where("model = 'logistic_regression' AND rank = 1").first()
    assert (top.feature, top.direction) == ("compa_ratio", -1)  # lower pay -> higher risk
    metrics = spark.read.format("delta").load(gold_io.gold_path(root, ml.METRICS_TABLE))
    assert {r.model for r in metrics.collect()} == set(ml.classifiers())
