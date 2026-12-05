"""Silver skew-aware transformation for `silver_crm_events`.

1. Parse `timestamp` -> UTC `event_ts` / `event_date`; parse the polymorphic `payload` JSON with one
   union schema (20 typed fields of all 5 event types; fields of other types stay NULL) and keep
   `payload_raw`.
2. Enrich with `silver_clients` (`client_tier`, `client_name`) using an explicit skew strategy
   (`VIP_CORP_001` ~45 % of events):
   - none      : broadcast + AQE disabled -> skewed sort-merge join (baseline for Spark UI)
   - broadcast : broadcast hash join of the 300-row dimension, events are never shuffled (default)
   - aqe       : sort-merge join with AQE skew-join splitting of oversized partitions
   - salting   : hot keys spread over SALT_BUCKETS salts, dimension rows replicated per salt
3. Quarantine: missing ids, unknown client, invalid event type / timestamp, payload missing the
   key field of its event type, duplicate `event_id`.

`--benchmark` runs the join over ALL Bronze events with every strategy in one Spark application
(job groups `crm_skew_<strategy>`) to produce the Spark UI / History Server evidence.
"""

from __future__ import annotations

import argparse
import time
from collections.abc import Iterator, Sequence
from contextlib import contextmanager
from datetime import date

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import functions as F

from dq.checks import (
    check_no_rows_matching,
    check_non_empty_partition,
    check_quarantine_ratio,
    check_rate_threshold,
    check_unique_key,
)
from spark_jobs.common import silver_io
from spark_jobs.common.spark_session import get_spark_session

SILVER_TABLE = "silver_crm_events"
QUARANTINE_TABLE = "crm_events"
DUPLICATE_REASON = "duplicate_event_id"
VIP_CLIENT = "VIP_CORP_001"
SKEWED_KEYS = (VIP_CLIENT,)
SALT_BUCKETS = 8
SKEW_STRATEGIES = ("none", "broadcast", "aqe", "salting")

EVENT_TYPES = ("page_view", "support_ticket", "contract_renewal", "api_call", "meeting_logged")
PAYLOAD_SCHEMA = (
    "path string, referrer string, duration_sec int, device string, "
    "ticket_id string, severity string, module string, sla_hours int, "
    "opportunity_id string, stage string, arr_delta_eur double, probability double, "
    "endpoint string, status_code int, latency_ms int, region string, "
    "meeting_type string, attendees_count int, outcome string, next_step_days int"
)
PAYLOAD_FIELDS = [field.split()[0] for field in PAYLOAD_SCHEMA.split(", ")]
REQUIRED_PAYLOAD_FIELD = {
    "page_view": "path",
    "support_ticket": "severity",
    "contract_renewal": "arr_delta_eur",
    "api_call": "latency_ms",
    "meeting_logged": "meeting_type",
}

_STRATEGY_CONF = {
    "none": {
        "spark.sql.autoBroadcastJoinThreshold": "-1",
        "spark.sql.adaptive.enabled": "false",
    },
    "broadcast": {"spark.sql.adaptive.enabled": "true"},
    "aqe": {
        "spark.sql.autoBroadcastJoinThreshold": "-1",
        "spark.sql.adaptive.enabled": "true",
        "spark.sql.adaptive.coalescePartitions.enabled": "false",
        "spark.sql.adaptive.skewJoin.enabled": "true",
        "spark.sql.adaptive.skewJoin.skewedPartitionFactor": "2",
        "spark.sql.adaptive.skewJoin.skewedPartitionThresholdInBytes": "256KB",
        "spark.sql.adaptive.advisoryPartitionSizeInBytes": "256KB",
    },
    "salting": {
        "spark.sql.autoBroadcastJoinThreshold": "-1",
        "spark.sql.adaptive.enabled": "false",
    },
}


@contextmanager
def skew_join_conf(spark: SparkSession, strategy: str) -> Iterator[None]:
    """Temporarily apply the Spark SQL settings of a skew strategy, then restore them."""
    if strategy not in _STRATEGY_CONF:
        raise ValueError(f"Unknown skew strategy {strategy!r}; use one of {SKEW_STRATEGIES}")
    settings = _STRATEGY_CONF[strategy]
    previous = {key: spark.conf.get(key, None) for key in settings}
    for key, value in settings.items():
        spark.conf.set(key, value)
    try:
        yield
    finally:
        for key, value in previous.items():
            if value is None:
                spark.conf.unset(key)
            else:
                spark.conf.set(key, value)


def join_clients(events: DataFrame, clients: DataFrame, strategy: str) -> DataFrame:
    """Left-join events to the client dimension with the chosen skew strategy."""
    dim = clients.select("client_id", F.col("tier").alias("client_tier"), F.col("client_name"))
    if strategy == "broadcast":
        return events.join(F.broadcast(dim), "client_id", "left")
    if strategy == "salting":
        is_hot_event = F.col("client_id").isin(*SKEWED_KEYS)
        salted_events = events.withColumn(
            "_salt",
            F.when(is_hot_event, F.pmod(F.xxhash64("event_id"), F.lit(SALT_BUCKETS)))
            .otherwise(F.lit(0))
            .cast("int"),
        )
        salted_dim = dim.withColumn(
            "_salt",
            F.explode(
                F.when(
                    F.col("client_id").isin(*SKEWED_KEYS),
                    F.sequence(F.lit(0), F.lit(SALT_BUCKETS - 1)),
                ).otherwise(F.array(F.lit(0)))
            ),
        )
        return salted_events.join(salted_dim, ["client_id", "_salt"], "left").drop("_salt")
    return events.join(dim, "client_id", "left")  # "none" / "aqe": plain shuffle join


def _missing_required_payload_field() -> Column:
    condition = F.lit(False)
    for event_type, field in REQUIRED_PAYLOAD_FIELD.items():
        condition = condition | ((F.col("event_type") == event_type) & F.col(field).isNull())
    return condition


def parse_events(bronze: DataFrame) -> DataFrame:
    """Type timestamps and flatten the polymorphic payload into typed columns."""
    parsed = (
        bronze.withColumnRenamed("payload", "payload_raw")
        .withColumnRenamed("timestamp", "timestamp_raw")
        .withColumn("event_id", silver_io.clean_str("event_id"))
        .withColumn("client_id", F.upper(silver_io.clean_str("client_id")))
        .withColumn("event_type", F.lower(silver_io.clean_str("event_type")))
        .withColumn("event_ts", F.to_timestamp(silver_io.clean_str("timestamp_raw")))
        .withColumn("event_date", F.to_date("event_ts"))
        .withColumn("_payload", F.from_json("payload_raw", PAYLOAD_SCHEMA))
    )
    flat = parsed.select(
        "*", *[F.col(f"_payload.{field}").alias(field) for field in PAYLOAD_FIELDS]
    ).drop("_payload")
    is_ticket = F.col("event_type") == "support_ticket"
    is_critical = F.coalesce(F.col("severity"), F.lit("")) == "critical"
    return flat.withColumn("is_critical_ticket", is_ticket & is_critical)


def evaluate_events(events_with_clients: DataFrame) -> DataFrame:
    evaluated = silver_io.with_dq_reasons(
        events_with_clients,
        [
            (F.col("event_id").isNull(), "missing_event_id"),
            (F.col("client_id").isNull(), "missing_client_id"),
            (F.col("client_id").isNotNull() & F.col("client_tier").isNull(), "unknown_client_id"),
            (
                F.col("event_type").isNull() | ~F.col("event_type").isin(*EVENT_TYPES),
                "invalid_event_type",
            ),
            (F.col("event_ts").isNull(), "invalid_timestamp"),
            (_missing_required_payload_field(), "invalid_payload"),
        ],
    )
    return silver_io.flag_duplicates(
        evaluated,
        ["event_id"],
        [F.col("event_ts").asc_nulls_last(), F.col("_source_file")],
        DUPLICATE_REASON,
    )


def _load_clients(spark: SparkSession, lakehouse_root: str | None) -> DataFrame:
    path = silver_io.silver_path(lakehouse_root, "silver_clients")
    if not silver_io.delta_exists(spark, path):
        raise FileNotFoundError(f"Run transform_clients first: {path} missing")
    return silver_io.read_delta(spark, path)


def run(
    spark: SparkSession,
    batch_date: str,
    lakehouse_root: str | None = None,
    run_id: str | None = None,
    skew_strategy: str = "broadcast",
) -> dict[str, int]:
    """Build one daily batch of `silver_crm_events` and apply the DQ gate."""
    date.fromisoformat(batch_date)
    run_id = silver_io.resolve_run_id(run_id, batch_date)

    bronze = silver_io.read_bronze_batch(spark, "crm_events", batch_date, lakehouse_root)
    if bronze is None:
        raise FileNotFoundError("Bronze table not found: crm_events")
    clients = _load_clients(spark, lakehouse_root)

    silver_path = silver_io.silver_path(lakehouse_root, SILVER_TABLE)
    with skew_join_conf(spark, skew_strategy):
        evaluated = evaluate_events(
            join_clients(parse_events(bronze), clients, skew_strategy)
        ).cache()
        valid, quarantine = silver_io.split_valid_quarantine(evaluated)
        silver_batch = valid.withColumn("_silver_updated_at", F.current_timestamp()).select(
            "event_id",
            "client_id",
            "client_name",
            "client_tier",
            "event_type",
            "event_ts",
            "event_date",
            *PAYLOAD_FIELDS,
            "is_critical_ticket",
            "payload_raw",
            "_batch_date",
            "_ingested_at",
            "_source_file",
            "_silver_updated_at",
        )
        silver_io.write_batch_partition(silver_batch, silver_path, batch_date)
        silver_io.write_batch_partition(
            quarantine, silver_io.quarantine_path(lakehouse_root, QUARANTINE_TABLE), batch_date
        )

    silver_all = silver_io.read_delta(spark, silver_path)
    written = silver_all.where(F.col("_batch_date") == F.lit(batch_date).cast("date"))
    n_valid, n_quarantined, n_total = written.count(), quarantine.count(), bronze.count()
    reasons = F.col(silver_io.DQ_REASONS_COL)
    n_unknown_clients = quarantine.where(F.array_contains(reasons, "unknown_client_id")).count()
    n_rule_failures = quarantine.where(
        F.size(F.array_remove(reasons, DUPLICATE_REASON)) > 0
    ).count()
    n_vip = written.where(F.col("client_id") == VIP_CLIENT).count()

    dq = {"run_id": run_id, "batch_date": batch_date}
    kw = {**dq, "layer": "silver", "table_name": SILVER_TABLE}
    results = [
        check_non_empty_partition(bronze, layer="bronze", table_name="crm_events", **dq),
        check_unique_key(written, ["event_id"], **kw),
        check_no_rows_matching(
            written, "client_tier IS NULL OR event_ts IS NULL", "enriched_tier_and_timestamp", **kw
        ),
        check_rate_threshold(
            n_unknown_clients, n_total, "unknown_client_id_rate", max_ratio=0.0, **kw
        ),
        check_rate_threshold(n_vip, n_valid, "vip_corp_001_event_share", max_ratio=0.60, **kw),
        check_quarantine_ratio(n_valid, n_rule_failures, table_name=SILVER_TABLE, **dq),
    ]
    evaluated.unpersist()
    silver_io.persist_and_enforce_dq(spark, results, lakehouse_root)

    return {SILVER_TABLE: n_valid, "quarantined_crm_events": n_quarantined, "vip_events": n_vip}


def benchmark_skew(
    spark: SparkSession,
    lakehouse_root: str | None = None,
    strategies: Sequence[str] = SKEW_STRATEGIES,
) -> list[dict[str, object]]:
    """Join ALL Bronze CRM events with every strategy (noop sink) and time each run."""
    events = silver_io.read_delta(spark, silver_io.bronze_path(lakehouse_root, "crm_events"))
    events = events.select(F.upper(F.col("client_id")).alias("client_id"), "event_id", "payload")
    clients = _load_clients(spark, lakehouse_root)

    n_partitions = int(spark.conf.get("spark.sql.shuffle.partitions"))
    print(f"\nRows per shuffle partition for hash(client_id) % {n_partitions} (skew evidence):")
    (
        events.groupBy(F.pmod(F.hash("client_id"), F.lit(n_partitions)).alias("partition"))
        .count()
        .orderBy(F.desc("count"))
        .show(n_partitions)
    )

    results: list[dict[str, object]] = []
    for strategy in strategies:
        with skew_join_conf(spark, strategy):
            spark.sparkContext.setJobGroup(
                f"crm_skew_{strategy}", f"crm_events x silver_clients join [{strategy}]"
            )
            started = time.perf_counter()
            join_clients(events, clients, strategy).write.format("noop").mode("overwrite").save()
            elapsed = round(time.perf_counter() - started, 2)
        results.append({"strategy": strategy, "seconds": elapsed})
        print(f"[benchmark] strategy={strategy:<9} join + noop write: {elapsed} s")
    return results


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Build silver_crm_events (skew-aware join).")
    parser.add_argument("--batch-date", help="Logical batch date (YYYY-MM-DD).")
    parser.add_argument("--lakehouse-root", default=None, help="Override Lakehouse root path.")
    parser.add_argument("--run-id", default=None, help="Orchestrator run identifier.")
    parser.add_argument(
        "--skew-strategy",
        default="broadcast",
        choices=SKEW_STRATEGIES,
        help="Join strategy against silver_clients (default: broadcast).",
    )
    parser.add_argument(
        "--benchmark",
        action="store_true",
        help="Compare all skew strategies over ALL Bronze events instead of building a batch.",
    )
    args = parser.parse_args()
    if not args.benchmark and not args.batch_date:
        parser.error("--batch-date is required unless --benchmark is used")
    return args


if __name__ == "__main__":
    args = parse_args()
    app = "silver-crm-events-benchmark" if args.benchmark else "silver-transform-crm-events"
    spark = get_spark_session(app)
    try:
        if args.benchmark:
            print(benchmark_skew(spark, args.lakehouse_root))
        else:
            print(run(spark, args.batch_date, args.lakehouse_root, args.run_id, args.skew_strategy))
    finally:
        spark.stop()
