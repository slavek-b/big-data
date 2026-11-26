"""Bronze ingestion for full-load reference datasets `projects` and `survey_questions`."""

from __future__ import annotations

import argparse

from pyspark.sql import SparkSession
from pyspark.sql.types import LongType, StringType, StructField, StructType

from spark_jobs.common.bronze_io import (
    CSV_OPTIONS,
    JSON_ARRAY_OPTIONS,
    ingest_full_load,
    string_schema,
    with_corrupt_record,
)
from spark_jobs.common.spark_session import get_spark_session

PROJECTS_RAW_SCHEMA = with_corrupt_record(
    string_schema("project_id", "client_id", "budget_eur", "status")
)

SURVEY_QUESTIONS_RAW_SCHEMA = with_corrupt_record(
    StructType(
        [
            StructField("question_id", StringType(), True),
            StructField("dimension", StringType(), True),
            StructField("scale_min", LongType(), True),
            StructField("scale_max", LongType(), True),
            StructField("prompt_text", StringType(), True),
        ]
    )
)


def run(
    spark: SparkSession,
    batch_date: str,
    landing_root: str | None = None,
    lakehouse_root: str | None = None,
) -> dict[str, int]:
    """Ingest `projects.csv` and `survey_questions.json` into Bronze Delta."""
    common = dict(batch_date=batch_date, landing_root=landing_root, lakehouse_root=lakehouse_root)
    return {
        "projects": ingest_full_load(
            spark,
            dataset="projects",
            file_name="projects.csv",
            fmt="csv",
            schema=PROJECTS_RAW_SCHEMA,
            options=CSV_OPTIONS,
            **common,
        ),
        "survey_questions": ingest_full_load(
            spark,
            dataset="survey_questions",
            file_name="survey_questions.json",
            fmt="json",
            schema=SURVEY_QUESTIONS_RAW_SCHEMA,
            options=JSON_ARRAY_OPTIONS,
            **common,
        ),
    }


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Ingest reference datasets into Bronze Delta.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--landing-root", default=None, help="Override Landing Zone path.")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("bronze-ingest-reference")
    try:
        print(run(spark, args.batch_date, args.landing_root, args.lakehouse_root))
    finally:
        spark.stop()
