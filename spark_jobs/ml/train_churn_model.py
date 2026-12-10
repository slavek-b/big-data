"""Bonus: churn model (Spark MLlib) on `gold_employee_churn_features`.

Label `churned_within_quarter` (left within 90 days after the Wave 1 snapshot, ~3 % positives).
- Features: numeric HR / timesheet / Wave 1 survey columns (survey NULLs = non-respondents are
  median-imputed inside the pipeline + `responded_wave1` flag) and one-hot department, seniority
  and work mode. Ids, raw rates (compa_ratio covers them) and target columns are excluded.
- Models: L2 logistic regression and random forest, same preprocessing (standardized features,
  so LR coefficients are comparable as importances).
- Evaluation: deterministic stratified k-fold cross-validation; ROC-AUC and PR-AUC on the pooled
  out-of-fold predictions (with only ~40 positives a single holdout split would be too noisy).
- Feature importance: model refit on all rows - |LR coefficient| (+ direction) and RF Gini.

Writes (full overwrite) `gold/ml_churn_model_metrics` and `gold/ml_churn_feature_importance`,
shown in the HR reporting view. Offline job - not part of the daily DAG.
"""

from __future__ import annotations

import argparse
from datetime import datetime, timezone

from pyspark.ml import Pipeline
from pyspark.ml.classification import LogisticRegression, RandomForestClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import (
    Imputer,
    OneHotEncoder,
    StandardScaler,
    StringIndexer,
    VectorAssembler,
)
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from spark_jobs.common import gold_io, silver_io
from spark_jobs.common.spark_session import get_spark_session
from spark_jobs.gold.build_employee_churn_features import DRIVER_COLS
from spark_jobs.gold.build_employee_churn_features import TABLE as FEATURES_TABLE

LABEL = "churned_within_quarter"
METRICS_TABLE = "ml_churn_model_metrics"
IMPORTANCE_TABLE = "ml_churn_feature_importance"
CATEGORICAL = ["department", "seniority_level", "work_mode"]
NUMERIC = [
    "distance_km",
    "compa_ratio",
    "tenure_years",
    "months_since_promotion",
    "early_days_logged",
    "early_avg_daily_hours",
    "early_weekend_days",
    "responded_wave1",
]
SURVEY = ["wave1_enps_score", *DRIVER_COLS]  # NULL when the employee skipped Wave 1
SEED = 42


def model_input(features: DataFrame, label: str = LABEL) -> DataFrame:
    return features.select(
        "emp_id",
        *CATEGORICAL,
        *[F.col(c).cast("double").alias(c) for c in NUMERIC + SURVEY],
        F.col(label).cast("double").alias("label"),
    )


def assign_folds(df: DataFrame, folds: int, seed: int = SEED) -> DataFrame:
    """Stratified, deterministic folds: rows of each class dealt round-robin in hash order."""
    order = Window.partitionBy("label").orderBy(F.xxhash64("emp_id", F.lit(seed)), "emp_id")
    return df.withColumn("fold", (F.row_number().over(order) - 1) % folds)


def build_pipeline(classifier) -> Pipeline:
    indexed = [f"{c}_idx" for c in CATEGORICAL]
    one_hot = [f"{c}_vec" for c in CATEGORICAL]
    imputed = [f"{c}_imp" for c in SURVEY]
    return Pipeline(
        stages=[
            StringIndexer(inputCols=CATEGORICAL, outputCols=indexed, handleInvalid="keep"),
            OneHotEncoder(inputCols=indexed, outputCols=one_hot),
            Imputer(inputCols=SURVEY, outputCols=imputed, strategy="median"),
            VectorAssembler(inputCols=NUMERIC + imputed + one_hot, outputCol="raw_features"),
            StandardScaler(inputCol="raw_features", outputCol="features", withMean=True),
            classifier,
        ]
    )


def classifiers() -> dict:
    return {
        "logistic_regression": LogisticRegression(regParam=0.1, elasticNetParam=0.0),
        "random_forest": RandomForestClassifier(
            numTrees=300, maxDepth=5, minInstancesPerNode=5, seed=SEED
        ),
    }


def out_of_fold_predictions(df: DataFrame, classifier, folds: int) -> DataFrame:
    """Score every row with a model trained on the other folds."""
    scored = None
    for fold in range(folds):
        model = build_pipeline(classifier.copy()).fit(df.where(F.col("fold") != fold))
        part = model.transform(df.where(F.col("fold") == fold)).select("label", "probability")
        scored = part if scored is None else scored.unionByName(part)
    return scored.cache()


def evaluate(scored: DataFrame) -> dict[str, float]:
    def auc(metric: str) -> float:
        evaluator = BinaryClassificationEvaluator(
            rawPredictionCol="probability", labelCol="label", metricName=metric
        )
        return round(evaluator.evaluate(scored), 4)

    return {"roc_auc": auc("areaUnderROC"), "pr_auc": auc("areaUnderPR")}


def feature_names(model, df: DataFrame) -> list[str]:
    """Vector slot names from the assembler metadata (one-hot slots as `column=value`)."""
    meta = model.transform(df.limit(1)).schema["raw_features"].metadata["ml_attr"]["attrs"]
    slots = sorted((a for group in meta.values() for a in group), key=lambda a: a["idx"])
    return [a["name"].replace("_imp", "").replace("_vec_", "=") for a in slots]


def importances(name: str, model, df: DataFrame) -> list[tuple]:
    fitted = model.stages[-1]
    names = feature_names(model, df)
    if name == "logistic_regression":
        values = fitted.coefficients.toArray().tolist()
        rows = [(n, abs(v), 1 if v > 0 else -1) for n, v in zip(names, values)]
    else:
        values = fitted.featureImportances.toArray().tolist()
        rows = [(n, v, None) for n, v in zip(names, values)]
    rows.sort(key=lambda r: r[1], reverse=True)
    return [(name, rank, n, round(v, 6), d) for rank, (n, v, d) in enumerate(rows, start=1)]


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    folds: int = 5,
) -> dict[str, dict[str, float]]:
    features = spark.read.format("delta").load(gold_io.gold_path(lakehouse_root, FEATURES_TABLE))
    df = assign_folds(model_input(features), folds).cache()
    rows, positives = df.count(), int(df.agg(F.sum("label")).first()[0])
    trained_at = datetime.now(timezone.utc).replace(tzinfo=None)

    metrics, ranked = [], []
    for name, classifier in classifiers().items():
        scored = out_of_fold_predictions(df, classifier, folds)
        scores = evaluate(scored)
        scored.unpersist()
        metrics.append((name, LABEL, batch_date, folds, rows, positives, *scores.values()))
        ranked += importances(name, build_pipeline(classifier.copy()).fit(df), df)

    metrics_df = spark.createDataFrame(
        metrics,
        "model string, label string, feature_snapshot_batch string, cv_folds int, rows long, "
        "positives int, roc_auc double, pr_auc double",
    ).withColumns(
        {
            "positive_rate": F.round(F.col("positives") / F.col("rows"), 4),
            "trained_at": F.lit(trained_at),
        }
    )
    importance_df = spark.createDataFrame(
        ranked, "model string, rank int, feature string, importance double, direction int"
    )
    silver_io.write_full_table(metrics_df, gold_io.gold_path(lakehouse_root, METRICS_TABLE))
    silver_io.write_full_table(importance_df, gold_io.gold_path(lakehouse_root, IMPORTANCE_TABLE))
    df.unpersist()
    return {m[0]: {"roc_auc": m[-2], "pr_auc": m[-1]} for m in metrics}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Train & evaluate the churn model (bonus).")
    parser.add_argument("--batch-date", required=True, help="Batch date the features were built.")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--folds", type=int, default=5, help="Stratified CV folds.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("ml-churn-model")
    try:
        results = run(spark, args.batch_date, args.lakehouse_root, args.folds)
        for model_name, result in results.items():
            roc, pr = result["roc_auc"], result["pr_auc"]
            print(f"[ml] {model_name:<20} ROC-AUC {roc:.3f}  PR-AUC {pr:.3f}")
        print(f"[ml] tables: gold/{METRICS_TABLE}, gold/{IMPORTANCE_TABLE}")
    finally:
        spark.stop()
