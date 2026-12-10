"""Gold mart `gold_hr_survey_comments` - written survey comments for the HR reporting view.

Grain: (survey_wave, department, seniority_level, work_mode, question_id, comment_text).
- Written answers to Q01-Q10 (`has_written_comment`) and the free-text `overall_comment`
  (question_id = 'OVERALL') of the kept Wave submissions (latest per employee and wave, group
  attributes from the SCD2 version valid on `submitted_date` - same rules as
  `gold_hr_enps_analytics`).
- comment_count = how many respondents of the group wrote this comment, avg_numeric_score = their
  mean score for the question (NULL for OVERALL). No emp_id / survey_id: the mart is aggregated so
  the reporting layer never exposes who wrote a comment.

Full rebuild from all Silver data, published with write-audit-publish (`gold_io`).
"""

from __future__ import annotations

import argparse

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from dq.checks import check_amount_reconciles
from spark_jobs.common import gold_io, silver_io
from spark_jobs.common.spark_session import get_spark_session
from spark_jobs.gold.build_hr_enps_analytics import GROUP, survey_waves, wave_respondents

TABLE = "gold_hr_survey_comments"
GRAIN = ["survey_wave", *GROUP, "question_id", "comment_text"]

SCHEMA = {
    "survey_wave": "string",
    "wave_number": "bigint",
    "department": "string",
    "seniority_level": "string",
    "work_mode": "string",
    "question_id": "string",
    "dimension": "string",
    "comment_text": "string",
    "comment_count": "bigint",
    "avg_numeric_score": "double",
}


def comment_rows(respondents: DataFrame, answers: DataFrame) -> DataFrame:
    """One row per written comment of a kept submission (answers + overall comment)."""
    context = respondents.select("survey_id", "survey_wave", "wave_number", *GROUP)
    written = (
        answers.where(F.col("has_written_comment"))
        .join(context, "survey_id", "inner")
        .select(
            "survey_wave",
            "wave_number",
            *GROUP,
            "question_id",
            "dimension",
            F.trim("written_answer").alias("comment_text"),
            F.col("numeric_score").cast("double").alias("numeric_score"),
        )
    )
    overall = respondents.where(F.col("has_overall_comment")).select(
        "survey_wave",
        "wave_number",
        *GROUP,
        F.lit("OVERALL").alias("question_id"),
        F.lit("overall").alias("dimension"),
        F.trim("overall_comment").alias("comment_text"),
        F.lit(None).cast("double").alias("numeric_score"),
    )
    return written.unionByName(overall)


def build_mart(comments: DataFrame) -> DataFrame:
    return comments.groupBy(
        "survey_wave", "wave_number", *GROUP, "question_id", "dimension", "comment_text"
    ).agg(
        F.count("*").alias("comment_count"),
        F.round(F.avg("numeric_score"), 2).alias("avg_numeric_score"),
    )


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> dict[str, int]:
    """Build and publish `gold_hr_survey_comments`."""
    run_id = silver_io.resolve_run_id(run_id, batch_date)
    responses = gold_io.read_silver(spark, "silver_survey_responses", lakehouse_root)
    answers = gold_io.read_silver(spark, "silver_survey_answers", lakehouse_root)
    employees = gold_io.read_silver(spark, "silver_employees_scd2", lakehouse_root)

    respondents = wave_respondents(responses, survey_waves(responses), employees).cache()
    comments = comment_rows(respondents, answers).cache()
    mart = build_mart(comments).cache()

    kw = {"run_id": run_id, "batch_date": batch_date, "layer": gold_io.LAYER, "table_name": TABLE}
    extra_checks = [
        check_amount_reconciles(
            comments.count(),
            mart.agg(F.sum("comment_count")).first()[0],
            "comment_count_reconciles",
            tolerance=0.0,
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
    for df in (mart, comments, respondents):
        df.unpersist()
    return {TABLE: rows}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build gold_hr_survey_comments.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("gold-hr-survey-comments")
    try:
        print(run(spark, args.batch_date, args.lakehouse_root, args.run_id))
    finally:
        spark.stop()
