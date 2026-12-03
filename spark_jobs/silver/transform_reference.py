"""Silver transformation for full-load reference dimensions.

- `silver_projects`         (from `bronze/projects`)         -> FK target for invoices & timesheets
- `silver_survey_questions` (from `bronze/survey_questions`) -> scale bounds for survey answers

Both are full-load snapshots: the Silver table is overwritten on every run (idempotent),
invalid rows go to `silver_quarantine/<table>` partitioned by the current `_batch_date`.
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
from dq.framework import DQCheckResult
from spark_jobs.common import silver_io
from spark_jobs.common.spark_session import get_spark_session

VALID_PROJECT_STATUSES = ("Planned", "Active", "Completed", "OnHold")
EXPECTED_QUESTION_COUNT = 10
LINEAGE_COLS = ["_batch_date", "_ingested_at", "_source_file"]


def _read_bronze_full_load(spark: SparkSession, table: str, lakehouse_root: str | None):
    path = silver_io.bronze_path(lakehouse_root, table)
    if not silver_io.delta_exists(spark, path):
        raise FileNotFoundError(f"Bronze table not found: {path}")
    return silver_io.read_delta(spark, path)


def _write_dimension(
    valid: DataFrame,
    quarantine: DataFrame,
    *,
    table: str,
    quarantine_table: str,
    batch_date: str,
    lakehouse_root: str | None,
) -> None:
    silver_io.write_full_table(
        valid.withColumn("_silver_updated_at", F.current_timestamp()),
        silver_io.silver_path(lakehouse_root, table),
    )
    silver_io.write_batch_partition(
        quarantine, silver_io.quarantine_path(lakehouse_root, quarantine_table), batch_date
    )


def transform_projects(
    spark: SparkSession, batch_date: str, lakehouse_root: str | None, run_id: str
) -> tuple[dict[str, int], list[DQCheckResult]]:
    """Build `silver/silver_projects` + `silver_quarantine/projects`."""
    typed = (
        _read_bronze_full_load(spark, "projects", lakehouse_root)
        .withColumn("budget_eur_raw", F.col("budget_eur"))
        .withColumn("project_id", silver_io.clean_str("project_id"))
        .withColumn("client_id", silver_io.clean_str("client_id"))
        .withColumn("budget_eur", silver_io.clean_str("budget_eur").cast("double"))
        .withColumn("status", silver_io.clean_str("status"))
        .withColumn("_batch_date", F.lit(batch_date).cast("date"))
    )
    evaluated = silver_io.with_dq_reasons(
        typed,
        [
            (F.col("project_id").isNull(), "missing_project_id"),
            (F.col("client_id").isNull(), "missing_client_id"),
            (F.col("budget_eur").isNull() | (F.col("budget_eur") < 0), "invalid_budget_eur"),
            (
                F.col("status").isNull() | ~F.col("status").isin(*VALID_PROJECT_STATUSES),
                "invalid_status",
            ),
        ],
    )
    valid, quarantine = silver_io.split_valid_quarantine(evaluated)
    valid = silver_io.deduplicate(
        valid, ["project_id"], [F.col("client_id"), F.col("budget_eur"), F.col("status")]
    ).select("project_id", "client_id", "budget_eur", "status", *LINEAGE_COLS)

    _write_dimension(
        valid,
        quarantine,
        table="silver_projects",
        quarantine_table="projects",
        batch_date=batch_date,
        lakehouse_root=lakehouse_root,
    )

    silver = silver_io.read_delta(spark, silver_io.silver_path(lakehouse_root, "silver_projects"))
    n_valid, n_quarantined = silver.count(), quarantine.count()
    dq = {"run_id": run_id, "batch_date": batch_date, "layer": "silver"}
    results = [
        check_no_rows_matching(
            silver, "project_id IS NULL", "not_null_project_id", table_name="silver_projects", **dq
        ),
        check_unique_key(silver, ["project_id"], table_name="silver_projects", **dq),
        check_quarantine_ratio(
            n_valid,
            n_quarantined,
            run_id=run_id,
            batch_date=batch_date,
            table_name="silver_projects",
        ),
    ]

    clients_path = silver_io.silver_path(lakehouse_root, "silver_clients")
    if silver_io.delta_exists(spark, clients_path):
        clients = silver_io.read_delta(spark, clients_path).select("client_id")
        unknown = silver.join(clients, "client_id", "left_anti").count()
        results.append(
            check_rate_threshold(
                unknown,
                n_valid,
                "unknown_client_id_rate",
                max_ratio=0.0,
                severity="WARN",
                table_name="silver_projects",
                **dq,
            )
        )
    return {"silver_projects": n_valid, "quarantined_projects": n_quarantined}, results


def transform_survey_questions(
    spark: SparkSession, batch_date: str, lakehouse_root: str | None, run_id: str
) -> tuple[dict[str, int], list[DQCheckResult]]:
    """Build `silver/silver_survey_questions` + `silver_quarantine/survey_questions`."""
    typed = (
        _read_bronze_full_load(spark, "survey_questions", lakehouse_root)
        .withColumn("question_id", F.upper(silver_io.clean_str("question_id")))
        .withColumn("dimension", silver_io.clean_str("dimension"))
        .withColumn("scale_min", F.col("scale_min").cast("int"))
        .withColumn("scale_max", F.col("scale_max").cast("int"))
        .withColumn("prompt_text", silver_io.clean_str("prompt_text"))
        .withColumn("_batch_date", F.lit(batch_date).cast("date"))
    )
    evaluated = silver_io.with_dq_reasons(
        typed,
        [
            (F.col("question_id").isNull(), "missing_question_id"),
            (F.col("dimension").isNull(), "missing_dimension"),
            (
                F.col("scale_min").isNull()
                | F.col("scale_max").isNull()
                | (F.col("scale_min") >= F.col("scale_max")),
                "invalid_scale",
            ),
        ],
    )
    valid, quarantine = silver_io.split_valid_quarantine(evaluated)
    valid = silver_io.deduplicate(
        valid, ["question_id"], [F.col("dimension"), F.col("scale_min"), F.col("scale_max")]
    ).select("question_id", "dimension", "scale_min", "scale_max", "prompt_text", *LINEAGE_COLS)

    _write_dimension(
        valid,
        quarantine,
        table="silver_survey_questions",
        quarantine_table="survey_questions",
        batch_date=batch_date,
        lakehouse_root=lakehouse_root,
    )

    silver = silver_io.read_delta(
        spark, silver_io.silver_path(lakehouse_root, "silver_survey_questions")
    )
    n_valid, n_quarantined = silver.count(), quarantine.count()
    dq = {"run_id": run_id, "batch_date": batch_date, "layer": "silver"}
    results = [
        check_unique_key(silver, ["question_id"], table_name="silver_survey_questions", **dq),
        check_rate_threshold(
            abs(n_valid - EXPECTED_QUESTION_COUNT),
            EXPECTED_QUESTION_COUNT,
            "expected_question_count",
            max_ratio=0.0,
            severity="ERROR",
            table_name="silver_survey_questions",
            **dq,
        ),
        check_quarantine_ratio(
            n_valid,
            n_quarantined,
            run_id=run_id,
            batch_date=batch_date,
            table_name="silver_survey_questions",
        ),
    ]
    return (
        {"silver_survey_questions": n_valid, "quarantined_survey_questions": n_quarantined},
        results,
    )


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> dict[str, int]:
    """Build both reference dimensions, persist DQ results once, then enforce the gate."""
    date.fromisoformat(batch_date)
    run_id = silver_io.resolve_run_id(run_id, batch_date)

    project_counts, project_results = transform_projects(spark, batch_date, lakehouse_root, run_id)
    question_counts, question_results = transform_survey_questions(
        spark, batch_date, lakehouse_root, run_id
    )
    silver_io.persist_and_enforce_dq(spark, project_results + question_results, lakehouse_root)
    return {**project_counts, **question_counts}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build silver_projects & silver_survey_questions.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("silver-transform-reference")
    try:
        print(run(spark, args.batch_date, args.lakehouse_root, args.run_id))
    finally:
        spark.stop()
