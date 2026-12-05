"""Gold mart `gold_hr_enps_analytics`.

Grain: (department, seniority_level, work_mode, survey_wave).
- survey_wave: derived here from gaps in `submitted_date` - a gap of more than WAVE_GAP_DAYS days
  starts a new wave (W1 = 2026-01-09..16, W2 = 2026-02-20..27 in the 200-day dataset).
- Respondents: valid `silver_survey_responses`; if an employee answered more than once in a wave,
  the latest submission wins (submitted_at DESC, survey_id DESC). Group attributes come from the
  SCD2 version valid on `submitted_date` (point-in-time).
- enps_score = (% Promoters - % Detractors) over respondents with a valid Q01 (-100..+100).
- avg_q02_* .. avg_q10_*: mean numeric score (1-5) per driver question of the kept submissions.
- Population & attrition: employees active on `wave_start` (SCD2 version valid that day), grouped
  by that version's attributes; voluntary / involuntary_attrition_rate = % of that population
  terminated within ATTRITION_HORIZON_DAYS after `wave_start` (same 90-day horizon as the churn
  target in `gold_employee_churn_features`).
Small groups give noisy eNPS: filter on respondent_count in reporting.

Full rebuild from all Silver data, published with write-audit-publish (`gold_io`).
"""

from __future__ import annotations

import argparse

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from dq.checks import check_amount_reconciles, check_no_rows_matching
from spark_jobs.common import gold_io, silver_io
from spark_jobs.common.spark_session import get_spark_session

TABLE = "gold_hr_enps_analytics"
GROUP = ["department", "seniority_level", "work_mode"]
GRAIN = [*GROUP, "survey_wave"]
WAVE_COLS = ["survey_wave", "wave_number", "wave_start", "wave_end"]
WAVE_GAP_DAYS = 7
ATTRITION_HORIZON_DAYS = 90
DRIVERS = {
    "Q02": "work_life_balance",
    "Q03": "compensation_fairness",
    "Q04": "manager_support",
    "Q05": "career_growth",
    "Q06": "role_clarity",
    "Q07": "team_collaboration",
    "Q08": "tools_and_processes",
    "Q09": "leadership_vision",
    "Q10": "recognition",
}
DRIVER_COLS = [f"avg_{qid.lower()}_{name}" for qid, name in DRIVERS.items()]
COUNT_COLS = [
    "headcount",
    "respondent_count",
    "enps_respondent_count",
    "promoter_count",
    "passive_count",
    "detractor_count",
    "voluntary_leavers",
    "involuntary_leavers",
]

SCHEMA = {
    "department": "string",
    "seniority_level": "string",
    "work_mode": "string",
    "survey_wave": "string",
    "wave_number": "bigint",
    "wave_start": "date",
    "wave_end": "date",
    "headcount": "bigint",
    "respondent_count": "bigint",
    "response_rate_pct": "double",
    "enps_respondent_count": "bigint",
    "promoter_count": "bigint",
    "passive_count": "bigint",
    "detractor_count": "bigint",
    "enps_score": "double",
    **{column: "double" for column in DRIVER_COLS},
    "voluntary_leavers": "bigint",
    "involuntary_leavers": "bigint",
    "voluntary_attrition_rate": "double",
    "involuntary_attrition_rate": "double",
}


def survey_waves(responses: DataFrame) -> DataFrame:
    """One row per wave: consecutive submission dates with gaps <= WAVE_GAP_DAYS form a wave."""
    order = Window.orderBy("submitted_date")
    gap = F.datediff("submitted_date", F.lag("submitted_date").over(order))
    return (
        responses.select("submitted_date")
        .distinct()
        .withColumn("_new_wave", F.when(gap.isNull() | (gap > WAVE_GAP_DAYS), 1).otherwise(0))
        .withColumn(
            "wave_number",
            F.sum("_new_wave").over(order.rowsBetween(Window.unboundedPreceding, 0)),
        )
        .groupBy("wave_number")
        .agg(F.min("submitted_date").alias("wave_start"), F.max("submitted_date").alias("wave_end"))
        .withColumn("survey_wave", F.concat(F.lit("W"), F.col("wave_number").cast("string")))
    )


def versions_valid_on(employees: DataFrame, df: DataFrame, date_col: str) -> DataFrame:
    """Attach the SCD2 version (group attributes) valid on `date_col` (point-in-time join)."""
    versions = employees.select(
        F.col("emp_id").alias("_emp_id"),
        F.col("valid_from").alias("_valid_from"),
        F.col("valid_to").alias("_valid_to"),
        F.col("is_active").alias("_is_active"),
        *GROUP,
    )
    on_version = (F.col("emp_id") == F.col("_emp_id")) & F.col(date_col).between(
        F.col("_valid_from"), F.col("_valid_to")
    )
    return df.join(F.broadcast(versions), on_version, "inner").drop(
        "_emp_id", "_valid_from", "_valid_to"
    )


def wave_respondents(responses: DataFrame, waves: DataFrame, employees: DataFrame) -> DataFrame:
    """Latest submission per (employee, wave) with the point-in-time group attributes."""
    in_wave = F.col("submitted_date").between(F.col("wave_start"), F.col("wave_end"))
    latest = Window.partitionBy("emp_id", "survey_wave").orderBy(
        F.col("submitted_at").desc(), F.col("survey_id").desc()
    )
    kept = (
        responses.join(F.broadcast(waves), in_wave, "inner")
        .withColumn("_rank", F.row_number().over(latest))
        .where(F.col("_rank") == 1)
        .drop("_rank")
    )
    return versions_valid_on(employees, kept, "submitted_date")


def enps_by_group(respondents: DataFrame, answers: DataFrame) -> DataFrame:
    category = F.col("enps_category")
    survey = respondents.groupBy(*GROUP, *WAVE_COLS).agg(
        F.countDistinct("emp_id").alias("respondent_count"),
        F.count(F.when(F.col("has_valid_enps"), True)).alias("enps_respondent_count"),
        F.count(F.when(category == "Promoter", True)).alias("promoter_count"),
        F.count(F.when(category == "Passive", True)).alias("passive_count"),
        F.count(F.when(category == "Detractor", True)).alias("detractor_count"),
    )
    drivers = (
        answers.where(F.col("question_id").isin(*DRIVERS))
        .join(respondents.select("survey_id", *GROUP, "survey_wave"), "survey_id", "inner")
        .groupBy(*GROUP, "survey_wave")
        .pivot("question_id", list(DRIVERS))
        .agg(F.round(F.avg("numeric_score"), 2))
    )
    for qid, column in zip(DRIVERS, DRIVER_COLS):
        drivers = drivers.withColumnRenamed(qid, column)
    return survey.join(drivers, [*GROUP, "survey_wave"], "left")


def attrition_by_group(waves: DataFrame, employees: DataFrame) -> DataFrame:
    """Population active on wave_start and its leavers within the attrition horizon."""
    leavers = (
        employees.where(F.col("termination_date").isNotNull())
        .groupBy("emp_id")
        .agg(
            F.min("termination_date").alias("termination_date"),
            F.max("churn_type").alias("churn"),
        )
    )
    population = versions_valid_on(
        employees, employees.select("emp_id").distinct().crossJoin(F.broadcast(waves)), "wave_start"
    ).where(F.col("_is_active"))
    left_in_horizon = F.col("termination_date").between(
        F.date_add("wave_start", 1), F.date_add("wave_start", ATTRITION_HORIZON_DAYS)
    )
    return (
        population.join(leavers, "emp_id", "left")
        .groupBy(*GROUP, *WAVE_COLS)
        .agg(
            F.count("*").alias("headcount"),
            F.count(F.when(left_in_horizon & (F.col("churn") == "voluntary"), True)).alias(
                "voluntary_leavers"
            ),
            F.count(F.when(left_in_horizon & (F.col("churn") == "involuntary"), True)).alias(
                "involuntary_leavers"
            ),
        )
    )


def build_mart(survey: DataFrame, attrition: DataFrame) -> DataFrame:
    return (
        attrition.join(survey, [*GROUP, *WAVE_COLS], "full")
        .na.fill(0, subset=COUNT_COLS)
        .withColumn(
            "response_rate_pct",
            gold_io.safe_ratio_pct(F.col("respondent_count"), F.col("headcount")),
        )
        .withColumn(
            "enps_score",
            gold_io.safe_ratio_pct(
                F.col("promoter_count") - F.col("detractor_count"),
                F.col("enps_respondent_count"),
            ),
        )
        .withColumn(
            "voluntary_attrition_rate",
            gold_io.safe_ratio_pct(F.col("voluntary_leavers"), F.col("headcount")),
        )
        .withColumn(
            "involuntary_attrition_rate",
            gold_io.safe_ratio_pct(F.col("involuntary_leavers"), F.col("headcount")),
        )
    )


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> dict[str, int]:
    """Build and publish `gold_hr_enps_analytics`."""
    run_id = silver_io.resolve_run_id(run_id, batch_date)
    responses = gold_io.read_silver(spark, "silver_survey_responses", lakehouse_root)
    answers = gold_io.read_silver(spark, "silver_survey_answers", lakehouse_root)
    employees = gold_io.read_silver(spark, "silver_employees_scd2", lakehouse_root)

    waves = survey_waves(responses).cache()
    respondents = wave_respondents(responses, waves, employees).cache()
    mart = build_mart(
        enps_by_group(respondents, answers), attrition_by_group(waves, employees)
    ).cache()

    kw = {"run_id": run_id, "batch_date": batch_date, "layer": gold_io.LAYER, "table_name": TABLE}
    expected_respondents = (
        responses.join(
            F.broadcast(waves),
            F.col("submitted_date").between(F.col("wave_start"), F.col("wave_end")),
        )
        .select("emp_id", "survey_wave")
        .distinct()
        .count()
    )
    extra_checks = [
        check_amount_reconciles(
            expected_respondents,
            mart.agg(F.sum("respondent_count")).first()[0],
            "respondents_reconcile_with_silver",
            tolerance=0.0,
            **kw,
        ),
        check_no_rows_matching(
            mart, ~F.col("enps_score").between(-100, 100), "enps_score_out_of_range", **kw
        ),
        check_no_rows_matching(
            mart,
            F.col("respondent_count") > F.col("headcount"),
            "respondents_exceed_headcount",
            severity="WARN",
            **kw,
        ),
    ]
    rows = gold_io.publish_gold_table(
        spark,
        mart,
        table=TABLE,
        grain=GRAIN,
        schema=SCHEMA,
        batch_date=batch_date,
        run_id=run_id,
        lakehouse_root=lakehouse_root,
        extra_checks=extra_checks,
    )
    for df in (mart, respondents, waves):
        df.unpersist()
    return {TABLE: rows}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build gold_hr_enps_analytics.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("gold-hr-enps-analytics")
    try:
        print(run(spark, args.batch_date, args.lakehouse_root, args.run_id))
    finally:
        spark.stop()
