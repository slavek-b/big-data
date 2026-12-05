"""Unit tests for `gold_client_engagement`: per-type metrics and reconciliation."""

from __future__ import annotations

from datetime import date
from pathlib import Path

from spark_jobs.common import gold_io, silver_io
from spark_jobs.gold import build_client_engagement as gold

DAY = "2026-01-05"
D = date(2026, 1, 5)
VIP = ("VIP_CORP_001", "VIP Corp", "Enterprise")
CLI = ("CLI_0002", "Client 2", "Standard")


def _setup(spark, root: str) -> None:
    rows = [
        # client, event_type, latency_ms, status_code, is_critical_ticket, arr_delta_eur
        (*VIP, "api_call", D, 100, 200, False, None),
        (*VIP, "api_call", D, 300, 503, False, None),
        (*VIP, "support_ticket", D, None, None, True, None),
        (*VIP, "support_ticket", D, None, None, False, None),
        (*VIP, "contract_renewal", D, None, None, False, 1000.0),
        (*VIP, "contract_renewal", D, None, None, False, -200.0),
        (*CLI, "page_view", D, None, None, False, None),
    ]
    df = spark.createDataFrame(
        rows,
        "client_id string, client_name string, client_tier string, event_type string, "
        "event_date date, latency_ms int, status_code int, is_critical_ticket boolean, "
        "arr_delta_eur double",
    )
    silver_io.write_full_table(df, silver_io.silver_path(root, "silver_crm_events"))


def test_engagement_metrics_per_event_type(spark, tmp_path: Path) -> None:
    root = str(tmp_path / "lakehouse")
    _setup(spark, root)
    assert gold.run(spark, DAY, root, run_id="t") == {gold.TABLE: 4}

    df = spark.read.format("delta").load(gold_io.gold_path(root, gold.TABLE))
    rows = {(r.client_id, r.event_type): r for r in df.collect()}
    api = rows[("VIP_CORP_001", "api_call")]
    assert (api.event_count, api.avg_api_latency_ms, api.api_error_count) == (2, 200.0, 1)
    tickets = rows[("VIP_CORP_001", "support_ticket")]
    assert (tickets.event_count, tickets.critical_ticket_count) == (2, 1)
    assert rows[("VIP_CORP_001", "contract_renewal")].pipeline_arr_delta_eur == 800.0
    page = rows[("CLI_0002", "page_view")]
    assert (page.avg_api_latency_ms, page.pipeline_arr_delta_eur, page.year_month) == (
        None,
        0.0,
        "2026-01",
    )

    gold.run(spark, DAY, root, run_id="t")  # idempotent re-run
    assert df.count() == 4
