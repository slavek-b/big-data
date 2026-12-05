"""Gold mart `gold_client_engagement`.

Grain: (client_id, client_tier, event_type, event_date) from valid `silver_crm_events`
(client name & tier were already joined in Silver from the clients dimension).
- event_count
- avg_api_latency_ms / api_error_count (status_code >= 400): `api_call` events only, else NULL / 0
- critical_ticket_count: `support_ticket` events flagged `is_critical_ticket` in Silver
- pipeline_arr_delta_eur: SUM(arr_delta_eur) of `contract_renewal` events, 0 for other types

Skew note: `VIP_CORP_001` owns ~45 % of all events, but this is a pure aggregation; Spark's
map-side partial aggregation collapses the hot key before the shuffle, so no salting is needed
(the skewed JOIN was handled in Silver, see architecture.md section 5).

Full rebuild from all Silver data, published with write-audit-publish (`gold_io`).
"""

from __future__ import annotations

import argparse

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from dq.checks import check_amount_reconciles
from spark_jobs.common import gold_io, silver_io
from spark_jobs.common.spark_session import get_spark_session

TABLE = "gold_client_engagement"
GRAIN = ["client_id", "client_tier", "event_type", "event_date"]
API_ERROR_STATUS = 400

SCHEMA = {
    "client_id": "string",
    "client_tier": "string",
    "event_type": "string",
    "event_date": "date",
    "client_name": "string",
    "year_month": "string",
    "event_count": "bigint",
    "avg_api_latency_ms": "double",
    "api_error_count": "bigint",
    "critical_ticket_count": "bigint",
    "pipeline_arr_delta_eur": "double",
}


def build_mart(events: DataFrame) -> DataFrame:
    is_api = F.col("event_type") == "api_call"
    return (
        events.groupBy(*GRAIN, "client_name")
        .agg(
            F.count("*").alias("event_count"),
            F.avg(F.when(is_api, F.col("latency_ms"))).alias("avg_api_latency_ms"),
            F.count(F.when(is_api & (F.col("status_code") >= API_ERROR_STATUS), True)).alias(
                "api_error_count"
            ),
            F.count(F.when(F.col("is_critical_ticket"), True)).alias("critical_ticket_count"),
            F.coalesce(F.sum("arr_delta_eur"), F.lit(0.0)).alias("pipeline_arr_delta_eur"),
        )
        .withColumn("year_month", gold_io.year_month("event_date"))
        .withColumn("avg_api_latency_ms", F.round("avg_api_latency_ms", 2))
        .withColumn("pipeline_arr_delta_eur", F.round("pipeline_arr_delta_eur", 2))
    )


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
) -> dict[str, int]:
    """Build and publish `gold_client_engagement`."""
    run_id = silver_io.resolve_run_id(run_id, batch_date)
    events = gold_io.read_silver(spark, "silver_crm_events", lakehouse_root)
    mart = build_mart(events).cache()

    kw = {"run_id": run_id, "batch_date": batch_date, "layer": gold_io.LAYER, "table_name": TABLE}
    silver_totals = events.agg(F.count("*"), F.sum("arr_delta_eur")).first()
    gold_totals = mart.agg(F.sum("event_count"), F.sum("pipeline_arr_delta_eur")).first()
    extra_checks = [
        check_amount_reconciles(
            silver_totals[0],
            gold_totals[0],
            "event_count_reconciles_with_silver",
            tolerance=0.0,
            **kw,
        ),
        check_amount_reconciles(
            silver_totals[1],
            gold_totals[1],
            "arr_delta_reconciles_with_silver",
            tolerance=0.01 * mart.count(),  # every row is rounded to cents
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
    mart.unpersist()
    return {TABLE: rows}


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build gold_client_engagement.")
    parser.add_argument("--batch-date", required=True, help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    return parser.parse_args()


if __name__ == "__main__":
    args = parse_args()
    spark = get_spark_session("gold-client-engagement")
    try:
        print(run(spark, args.batch_date, args.lakehouse_root, args.run_id))
    finally:
        spark.stop()
