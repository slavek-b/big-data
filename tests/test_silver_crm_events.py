"""Unit tests for `silver_crm_events`: payload parsing, enrichment, quarantine, skew strategies."""

from __future__ import annotations

import json
from datetime import date, datetime
from pathlib import Path

from spark_jobs.common import silver_io
from spark_jobs.silver import transform_crm_events as crm

DAY = "2026-01-05"
BATCH = date.fromisoformat(DAY)
TS = f"{DAY}T10:00:00Z"
BRONZE_CRM_SCHEMA = (
    "event_id string, client_id string, event_type string, timestamp string, payload string, "
    "_corrupt_record string, _batch_date date, _ingested_at timestamp, _source_file string"
)
API = json.dumps(
    {"endpoint": "/v1/metrics", "status_code": 200, "latency_ms": 123, "region": "eu-west-1"}
)
TICKET = json.dumps({"ticket_id": "T1", "severity": "critical", "module": "rbac", "sla_hours": 4})
RENEWAL = json.dumps(
    {"opportunity_id": "OPP-1", "stage": "negotiation", "arr_delta_eur": 1500.5, "probability": 0.3}
)
PAGE = json.dumps({"path": "/home", "referrer": "ads", "duration_sec": 10, "device": "mobile"})

EVENTS = [
    ("E1", "VIP_CORP_001", "api_call", TS, API),
    ("E2", "CLI_2", "support_ticket", TS, TICKET),
    ("E3", "CLI_2", "contract_renewal", TS, RENEWAL),
    ("E3", "CLI_2", "contract_renewal", TS, RENEWAL),  # duplicate
    ("E4", "CLI_9", "page_view", TS, PAGE),  # unknown client
    ("E5", "CLI_2", "fax", TS, PAGE),  # invalid event type
    ("E6", "CLI_2", "page_view", "yesterday", PAGE),  # invalid timestamp
    ("E7", "CLI_2", "meeting_logged", TS, "not json"),  # payload without meeting_type
]


def _setup(spark, root: str) -> None:
    rows = [(*e, None, BATCH, datetime(2026, 1, 5), "file:///crm/part-000") for e in EVENTS]
    bronze = spark.createDataFrame(rows, BRONZE_CRM_SCHEMA)
    silver_io.write_batch_partition(bronze, silver_io.bronze_path(root, "crm_events"), DAY)
    clients = spark.createDataFrame(
        [("VIP_CORP_001", "VIP Corporation", "Enterprise"), ("CLI_2", "Acme", "Gold")],
        "client_id string, client_name string, tier string",
    )
    silver_io.write_full_table(clients, silver_io.silver_path(root, "silver_clients"))


def _silver(spark, root: str):
    return spark.read.format("delta").load(silver_io.silver_path(root, "silver_crm_events"))


def test_crm_events_parsed_enriched_quarantined_idempotent(spark, tmp_path: Path) -> None:
    root = str(tmp_path / "lakehouse")
    _setup(spark, root)

    for _ in range(2):
        counts = crm.run(spark, DAY, root, run_id="test")
    assert counts == {"silver_crm_events": 3, "quarantined_crm_events": 5, "vip_events": 1}

    rows = {r["event_id"]: r for r in _silver(spark, root).collect()}
    assert (rows["E1"]["client_tier"], rows["E1"]["latency_ms"], rows["E1"]["status_code"]) == (
        "Enterprise",
        123,
        200,
    )
    assert rows["E2"]["is_critical_ticket"] is True
    assert rows["E3"]["arr_delta_eur"] == 1500.5
    assert rows["E1"]["event_ts"] == datetime(2026, 1, 5, 10, 0)
    assert json.loads(rows["E1"]["payload_raw"])["region"] == "eu-west-1"

    quarantine = spark.read.format("delta").load(silver_io.quarantine_path(root, "crm_events"))
    assert sorted(sorted(r["dq_reasons"]) for r in quarantine.collect()) == [
        ["duplicate_event_id"],
        ["invalid_event_type"],
        ["invalid_payload"],
        ["invalid_timestamp"],
        ["unknown_client_id"],
    ]


def test_all_skew_strategies_give_identical_results_and_restore_conf(spark, tmp_path: Path) -> None:
    before = spark.conf.get("spark.sql.autoBroadcastJoinThreshold")
    outputs = {}
    for strategy in crm.SKEW_STRATEGIES:
        root = str(tmp_path / strategy)
        _setup(spark, root)
        crm.run(spark, DAY, root, run_id="test", skew_strategy=strategy)
        outputs[strategy] = sorted(
            (r["event_id"], r["client_tier"]) for r in _silver(spark, root).collect()
        )

    assert all(result == outputs["broadcast"] for result in outputs.values())
    assert spark.conf.get("spark.sql.autoBroadcastJoinThreshold") == before
