"""Silver transformation & quarantine for survey responses and exploded answers.

silver_survey_responses (one row per survey_id, partitioned by `_batch_date`)
- Quarantine: missing ids, unknown employee (not in silver_employees_scd2), unparseable
  `submitted_at`, `answers` not a 10-element array, duplicate `survey_id`
  (tie-breaker: valid row first, earliest `submitted_at`, `_source_file`).
- `enps_category`: Promoter 9-10, Passive 7-8, Detractor 0-6. An out-of-range `enps_score`
  keeps the response (driver answers stay usable) with `has_valid_enps = false` and
  `enps_category = NULL`; the matching Q01 answer is quarantined at answer level.

silver_survey_answers (one row per survey_id x question_id)
- `posexplode()` of `answers`, joined with `silver_survey_questions`.
- Quarantine: missing/unknown question, dimension mismatch, NULL score, score outside
  [scale_min, scale_max] (e.g. -1, 11), duplicate (survey_id, question_id).
- Blank/NULL `written_answer` is NOT an error: normalised to NULL, `has_written_comment=false`.
"""

from __future__ import annotations

import argparse
from datetime import date

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from dq.checks import (
    check_no_rows_matching,
    check_quarantine_ratio,
    check_rate_threshold,
    check_unique_key,
)
from spark_jobs.common import silver_io
from spark_jobs.common.spark_session import get_spark_session

RESPONSES_TABLE = "silver_survey_responses"
ANSWERS_TABLE = "silver_survey_answers"
EXPECTED_ANSWERS = 10
ANSWERS_SCHEMA = (
    "array<struct<question_id:string,dimension:string,numeric_score:int,written_answer:string>>"
)
LINEAGE_COLS = ["_batch_date", "_ingested_at", "_source_file"]
MAX_DUPLICATE_RATE = 0.10
MAX_MISSING_COMMENT_RATE = 0.02


def _require(spark: SparkSession, path: str, hint: str) -> DataFrame:
    if not silver_io.delta_exists(spark, path):
        raise FileNotFoundError(f"{hint}: {path} missing")
    return silver_io.read_delta(spark, path)


def _blank_to_null(column: F.Column) -> F.Column:
    trimmed = F.trim(column)
    return F.when(F.length(trimmed) > 0, trimmed)


def _rule_failures(quarantine: DataFrame, duplicate_reason: str) -> int:
    remaining = F.array_remove(F.col(silver_io.DQ_REASONS_COL), duplicate_reason)
    return quarantine.where(F.size(remaining) > 0).count()


def evaluate_responses(bronze: DataFrame, employees: DataFrame) -> DataFrame:
    known_emps = employees.select("emp_id").distinct().withColumn("_emp_known", F.lit(True))
    typed = (
        bronze.withColumn("survey_id", silver_io.clean_str("survey_id"))
        .withColumn("emp_id", F.upper(silver_io.clean_str("emp_id")))
        .withColumn("submitted_at_raw", F.col("submitted_at"))
        .withColumn("submitted_at", F.to_timestamp(silver_io.clean_str("submitted_at_raw")))
        .withColumn("submitted_date", F.to_date("submitted_at"))
        .withColumn("answers_parsed", F.from_json("answers", ANSWERS_SCHEMA))
        .join(F.broadcast(known_emps), "emp_id", "left")
    )
    evaluated = silver_io.with_dq_reasons(
        typed,
        [
            (F.col("survey_id").isNull(), "missing_survey_id"),
            (F.col("emp_id").isNull(), "missing_emp_id"),
            (F.col("emp_id").isNotNull() & F.col("_emp_known").isNull(), "unknown_emp_id"),
            (F.col("submitted_at").isNull(), "invalid_submitted_at"),
            (
                F.col("answers_parsed").isNull() | (F.size("answers_parsed") != EXPECTED_ANSWERS),
                "invalid_answers",
            ),
        ],
    )
    return silver_io.flag_duplicates(
        evaluated,
        ["survey_id"],
        [F.col("submitted_at").asc_nulls_last(), F.col("_source_file")],
        "duplicate_survey_id",
    ).drop("_emp_known")


def build_responses(valid: DataFrame) -> DataFrame:
    enps = F.col("enps_score")
    return (
        valid.withColumn("has_valid_enps", F.coalesce(enps.between(0, 10), F.lit(False)))
        .withColumn(
            "enps_category",
            F.when(enps.between(9, 10), "Promoter")
            .when(enps.between(7, 8), "Passive")
            .when(enps.between(0, 6), "Detractor"),
        )
        .withColumn("overall_comment", _blank_to_null(F.col("overall_comment")))
        .withColumn("has_overall_comment", F.col("overall_comment").isNotNull())
        .withColumn("_silver_updated_at", F.current_timestamp())
        .select(
            "survey_id",
            "emp_id",
            "submitted_at",
            "submitted_date",
            "enps_score",
            "has_valid_enps",
            "enps_category",
            "overall_comment",
            "has_overall_comment",
            *LINEAGE_COLS,
            "_silver_updated_at",
        )
    )


def evaluate_answers(valid_responses: DataFrame, questions: DataFrame) -> DataFrame:
    catalog = questions.select(
        F.col("question_id").alias("_q_id"),
        F.col("dimension").alias("_q_dimension"),
        "scale_min",
        "scale_max",
    )
    exploded = valid_responses.select(
        "survey_id",
        "emp_id",
        "submitted_date",
        *LINEAGE_COLS,
        F.posexplode("answers_parsed").alias("answer_position", "a"),
    ).select(
        "survey_id",
        "emp_id",
        "submitted_date",
        *LINEAGE_COLS,
        "answer_position",
        F.upper(_blank_to_null(F.col("a.question_id"))).alias("question_id"),
        _blank_to_null(F.col("a.dimension")).alias("dimension"),
        F.col("a.numeric_score").alias("numeric_score"),
        F.col("a.written_answer").alias("written_answer_raw"),
    )
    joined = (
        exploded.join(F.broadcast(catalog), F.col("question_id") == F.col("_q_id"), "left")
        .withColumn("written_answer", _blank_to_null(F.col("written_answer_raw")))
        .withColumn("has_written_comment", F.col("written_answer").isNotNull())
    )
    evaluated = silver_io.with_dq_reasons(
        joined,
        [
            (F.col("question_id").isNull(), "missing_question_id"),
            (F.col("question_id").isNotNull() & F.col("_q_id").isNull(), "unknown_question_id"),
            (F.col("dimension") != F.col("_q_dimension"), "dimension_mismatch"),
            (F.col("numeric_score").isNull(), "missing_numeric_score"),
            (
                (F.col("numeric_score") < F.col("scale_min"))
                | (F.col("numeric_score") > F.col("scale_max")),
                "score_out_of_range",
            ),
        ],
    )
    return silver_io.flag_duplicates(
        evaluated, ["survey_id", "question_id"], [F.col("answer_position")], "duplicate_answer"
    ).drop("_q_id", "_q_dimension")


def build_answers(valid: DataFrame) -> DataFrame:
    return valid.withColumn("_silver_updated_at", F.current_timestamp()).select(
        "survey_id",
        "emp_id",
        "submitted_date",
        "question_id",
        "dimension",
        "scale_min",
        "scale_max",
        "numeric_score",
        "written_answer",
        "has_written_comment",
        "answer_position",
        *LINEAGE_COLS,
        "_silver_updated_at",
    )


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> dict[str, int]:
    """Build one daily batch of survey responses & answers (non-wave days give empty batches)."""
    date.fromisoformat(batch_date)
    run_id = silver_io.resolve_run_id(run_id, batch_date)
    empty = {
        RESPONSES_TABLE: 0,
        "quarantined_survey_responses": 0,
        ANSWERS_TABLE: 0,
        "quarantined_survey_answers": 0,
    }

    bronze = silver_io.read_bronze_batch(spark, "employee_surveys", batch_date, lakehouse_root)
    if bronze is None:
        print(f"[silver] employee_surveys: no Bronze table yet for {batch_date}, skipped")
        return empty
    questions = _require(
        spark,
        silver_io.silver_path(lakehouse_root, "silver_survey_questions"),
        "Run transform_reference first",
    )
    employees = _require(
        spark,
        silver_io.silver_path(lakehouse_root, "silver_employees_scd2"),
        "Run transform_employees_scd2 first",
    )

    evaluated_responses = evaluate_responses(bronze, employees).cache()
    valid_responses, quarantine_responses = silver_io.split_valid_quarantine(evaluated_responses)
    evaluated_answers = evaluate_answers(valid_responses, questions).cache()
    valid_answers, quarantine_answers = silver_io.split_valid_quarantine(evaluated_answers)

    paths = {
        RESPONSES_TABLE: silver_io.silver_path(lakehouse_root, RESPONSES_TABLE),
        ANSWERS_TABLE: silver_io.silver_path(lakehouse_root, ANSWERS_TABLE),
    }
    silver_io.write_batch_partition(
        build_responses(valid_responses), paths[RESPONSES_TABLE], batch_date
    )
    silver_io.write_batch_partition(build_answers(valid_answers), paths[ANSWERS_TABLE], batch_date)
    silver_io.write_batch_partition(
        quarantine_responses.drop("answers_parsed"),
        silver_io.quarantine_path(lakehouse_root, "survey_responses"),
        batch_date,
    )
    silver_io.write_batch_partition(
        quarantine_answers,
        silver_io.quarantine_path(lakehouse_root, "survey_answers"),
        batch_date,
    )

    batch_filter = F.col("_batch_date") == F.lit(batch_date).cast("date")
    responses_all = silver_io.read_delta(spark, paths[RESPONSES_TABLE])
    answers_all = silver_io.read_delta(spark, paths[ANSWERS_TABLE])
    responses = responses_all.where(batch_filter)
    answers = answers_all.where(batch_filter)

    n_responses, n_answers, n_bronze = responses.count(), answers.count(), bronze.count()
    n_q_responses, n_q_answers = quarantine_responses.count(), quarantine_answers.count()
    n_duplicates = quarantine_responses.where(
        F.array_contains(F.col(silver_io.DQ_REASONS_COL), "duplicate_survey_id")
    ).count()

    dq = {"run_id": run_id, "batch_date": batch_date}
    resp_kw = {**dq, "layer": "silver", "table_name": RESPONSES_TABLE}
    ans_kw = {**dq, "layer": "silver", "table_name": ANSWERS_TABLE}
    results = [
        check_unique_key(responses, ["survey_id"], **resp_kw),
        check_rate_threshold(
            responses.where("NOT has_valid_enps").count(),
            n_responses,
            "invalid_enps_score_count",
            max_ratio=0.0,
            **resp_kw,
        ),
        check_rate_threshold(
            n_duplicates, n_bronze, "duplicate_rate", max_ratio=MAX_DUPLICATE_RATE, **resp_kw
        ),
        check_quarantine_ratio(
            n_responses,
            _rule_failures(quarantine_responses, "duplicate_survey_id"),
            table_name=RESPONSES_TABLE,
            **dq,
        ),
        check_unique_key(answers, ["survey_id", "question_id"], **ans_kw),
        check_no_rows_matching(
            answers,
            "numeric_score IS NULL OR numeric_score < scale_min OR numeric_score > scale_max",
            "score_within_scale",
            **ans_kw,
        ),
        check_rate_threshold(
            answers.where("NOT has_written_comment").count(),
            n_answers,
            "missing_written_comment_rate",
            max_ratio=MAX_MISSING_COMMENT_RATE,
            **ans_kw,
        ),
        check_quarantine_ratio(
            n_answers,
            _rule_failures(quarantine_answers, "duplicate_answer"),
            table_name=ANSWERS_TABLE,
            **dq,
        ),
    ]
    evaluated_answers.unpersist()
    evaluated_responses.unpersist()
    silver_io.persist_and_enforce_dq(spark, results, lakehouse_root)

    return {
        RESPONSES_TABLE: n_responses,
        "quarantined_survey_responses": n_q_responses,
        ANSWERS_TABLE: n_answers,
        "quarantined_survey_answers": n_q_answers,
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build silver survey responses & answers.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("silver-transform-surveys")
    try:
        print(run(spark, args.batch_date, args.lakehouse_root, args.run_id))
    finally:
        spark.stop()
