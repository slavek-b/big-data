"""Gold ML feature table `gold_employee_churn_features` (point-in-time, leak-free).

Grain: emp_id - one row per employee active on the snapshot date.
- snapshot_date = day after the end of survey Wave 1 (2026-01-17 = "day 17" in the 200-day data).
  Every feature uses ONLY information known on that date:
  - attributes of the SCD2 version valid on snapshot_date (no later promotions / transfers),
  - compa_ratio = hourly_rate_eur / median(hourly_rate_eur) of the snapshot population with the
    same (department, seniority_level),
  - tenure_years, months_since_promotion (since hire when never promoted),
  - early timesheet behaviour from the first work_date up to snapshot_date (days logged, total &
    average daily hours, weekend work days),
  - Wave 1 survey: eNPS (Q01) and Q02-Q10 numeric scores of the latest Wave 1 submission
    (NULL + responded_wave1 = false for non-respondents).
- Targets (never use as features, prefix `target_` / `churned_`):
  churned_within_quarter = 1 when the employee is terminated within TARGET_HORIZON_DAYS after
  snapshot_date (any churn type); churned_voluntarily_within_quarter only counts voluntary churn.

Full rebuild from all Silver data, published with write-audit-publish (`gold_io`).
"""

from __future__ import annotations

import argparse
from datetime import timedelta

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from dq.checks import check_no_rows_matching
from spark_jobs.common import gold_io, silver_io
from spark_jobs.common.spark_session import get_spark_session
from spark_jobs.gold.build_hr_enps_analytics import DRIVERS, survey_waves

TABLE = "gold_employee_churn_features"
GRAIN = ["emp_id"]
TARGET_HORIZON_DAYS = 90
DRIVER_COLS = [f"{qid.lower()}_{name}" for qid, name in DRIVERS.items()]

SCHEMA = {
    "emp_id": "string",
    "snapshot_date": "date",
    "department": "string",
    "seniority_level": "string",
    "work_mode": "string",
    "manager_id": "string",
    "distance_km": "double",
    "hourly_rate_eur": "double",
    "peer_median_rate_eur": "double",
    "compa_ratio": "double",
    "tenure_years": "double",
    "months_since_promotion": "double",
    "early_days_logged": "bigint",
    "early_total_hours": "double",
    "early_avg_daily_hours": "double",
    "early_weekend_days": "bigint",
    "responded_wave1": "boolean",
    "wave1_enps_score": "double",
    **{column: "double" for column in DRIVER_COLS},
    "target_horizon_end": "date",
    "target_termination_date": "date",
    "target_churn_type": "string",
    "churned_within_quarter": "int",
    "churned_voluntarily_within_quarter": "int",
}


def snapshot_population(employees: DataFrame, snapshot: str) -> DataFrame:
    """SCD2 version valid on the snapshot date for employees still active then."""
    on_snapshot = F.lit(snapshot).cast("date")
    peers = Window.partitionBy("department", "seniority_level")
    return (
        employees.where(
            on_snapshot.between(F.col("valid_from"), F.col("valid_to")) & F.col("is_active")
        )
        .select(
            "emp_id",
            on_snapshot.alias("snapshot_date"),
            "department",
            "seniority_level",
            "work_mode",
            F.col("manager_id").cast("string").alias("manager_id"),
            F.col("distance_km").cast("double").alias("distance_km"),
            F.col("hourly_rate_eur").cast("double").alias("hourly_rate_eur"),
            "hire_date",
            "last_promotion_date",
        )
        .withColumn("peer_median_rate_eur", F.median("hourly_rate_eur").over(peers))
        .withColumn(
            "compa_ratio", F.round(F.col("hourly_rate_eur") / F.col("peer_median_rate_eur"), 4)
        )
        .withColumn(
            "tenure_years",
            F.round(F.datediff("snapshot_date", "hire_date") / F.lit(365.25), 2),
        )
        .withColumn(
            "months_since_promotion",
            F.round(
                F.months_between(
                    "snapshot_date", F.coalesce("last_promotion_date", "hire_date")
                ),
                1,
            ),
        )
    )


def early_timesheet_features(timesheets: DataFrame, snapshot: str) -> DataFrame:
    is_weekend = F.dayofweek("work_date").isin(1, 7)
    return (
        timesheets.where(F.col("work_date") <= F.lit(snapshot).cast("date"))
        .groupBy("emp_id")
        .agg(
            F.countDistinct("work_date").alias("early_days_logged"),
            F.round(F.sum("hours"), 2).alias("early_total_hours"),
            F.countDistinct(F.when(is_weekend, F.col("work_date"))).alias("early_weekend_days"),
        )
        .withColumn(
            "early_avg_daily_hours",
            F.round(F.col("early_total_hours") / F.col("early_days_logged"), 2),
        )
    )


def wave1_survey_features(responses: DataFrame, answers: DataFrame, wave1: dict) -> DataFrame:
    """Latest Wave 1 submission per employee: eNPS + Q02-Q10 numeric scores."""
    latest = Window.partitionBy("emp_id").orderBy(
        F.col("submitted_at").desc(), F.col("survey_id").desc()
    )
    kept = (
        responses.where(F.col("submitted_date").between(wave1["start"], wave1["end"]))
        .withColumn("_rank", F.row_number().over(latest))
        .where(F.col("_rank") == 1)
        .select(
            "emp_id",
            "survey_id",
            F.col("enps_score").cast("double").alias("wave1_enps_score"),
        )
    )
    scores = (
        answers.where(F.col("question_id").isin(*DRIVERS))
        .join(kept.select("survey_id"), "survey_id", "inner")
        .groupBy("survey_id")
        .pivot("question_id", list(DRIVERS))
        .agg(F.first(F.col("numeric_score").cast("double")))
    )
    for qid, column in zip(DRIVERS, DRIVER_COLS):
        scores = scores.withColumnRenamed(qid, column)
    return kept.join(scores, "survey_id", "left").drop("survey_id")


def churn_targets(employees: DataFrame, snapshot: str) -> DataFrame:
    horizon_end = F.date_add(F.lit(snapshot).cast("date"), TARGET_HORIZON_DAYS)
    return (
        employees.where(F.col("termination_date").isNotNull())
        .groupBy("emp_id")
        .agg(
            F.min("termination_date").alias("target_termination_date"),
            F.max("churn_type").alias("target_churn_type"),
        )
        .where(F.col("target_termination_date") <= horizon_end)
    )


def build_features(
    population: DataFrame, early: DataFrame, survey: DataFrame, targets: DataFrame, snapshot: str
) -> DataFrame:
    churned = F.col("target_termination_date").isNotNull()
    return (
        population.join(early, "emp_id", "left")
        .join(survey, "emp_id", "left")
        .join(targets, "emp_id", "left")
        .na.fill(0, subset=["early_days_logged", "early_weekend_days"])
        .na.fill(0.0, subset=["early_total_hours"])
        .withColumn("responded_wave1", F.col("wave1_enps_score").isNotNull())
        .withColumn(
            "target_horizon_end",
            F.date_add(F.lit(snapshot).cast("date"), TARGET_HORIZON_DAYS),
        )
        .withColumn("churned_within_quarter", churned.cast("int"))
        .withColumn(
            "churned_voluntarily_within_quarter",
            (churned & (F.col("target_churn_type") == "voluntary")).cast("int"),
        )
    )


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> dict[str, int]:
    """Build and publish `gold_employee_churn_features`."""
    run_id = silver_io.resolve_run_id(run_id, batch_date)
    employees = gold_io.read_silver(spark, "silver_employees_scd2", lakehouse_root)
    timesheets = gold_io.read_silver(spark, "silver_timesheets", lakehouse_root)
    responses = gold_io.read_silver(spark, "silver_survey_responses", lakehouse_root)
    answers = gold_io.read_silver(spark, "silver_survey_answers", lakehouse_root)

    wave1_row = survey_waves(responses).orderBy("wave_number").first()
    wave1 = {"start": wave1_row["wave_start"], "end": wave1_row["wave_end"]}
    snapshot = (wave1_row["wave_end"] + timedelta(days=1)).isoformat()

    features = build_features(
        snapshot_population(employees, snapshot),
        early_timesheet_features(timesheets, snapshot),
        wave1_survey_features(responses, answers, wave1),
        churn_targets(employees, snapshot),
        snapshot,
    ).cache()

    data_end = timesheets.agg(F.max("work_date")).first()[0]
    kw = {"run_id": run_id, "batch_date": batch_date, "layer": gold_io.LAYER, "table_name": TABLE}
    extra_checks = [
        check_no_rows_matching(
            features,
            F.col("target_termination_date") <= F.col("snapshot_date"),
            "target_leak_terminated_before_snapshot",
            **kw,
        ),
        check_no_rows_matching(
            features,
            F.col("target_horizon_end") > F.lit(data_end),
            "target_horizon_not_fully_observed",
            severity="WARN",
            **kw,
        ),
        check_no_rows_matching(
            features, ~F.col("compa_ratio").between(0.2, 5.0), "compa_ratio_out_of_range", **kw
        ),
    ]
    rows = gold_io.publish_gold_table(
        spark,
        features,
        table=TABLE,
        grain=GRAIN,
        schema=SCHEMA,
        batch_date=batch_date,
        run_id=run_id,
        lakehouse_root=lakehouse_root,
        extra_checks=extra_checks,
    )
    features.unpersist()
    return {TABLE: rows}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build gold_employee_churn_features.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("gold-employee-churn-features")
    try:
        print(run(spark, args.batch_date, args.lakehouse_root, args.run_id))
    finally:
        spark.stop()
