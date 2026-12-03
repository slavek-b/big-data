"""Unit tests for `silver_fx_rates_daily`: calendar spine, LOCF, quarantine and DQ gate."""

from __future__ import annotations

from datetime import date, datetime

import pytest

from dq.framework import DQGateFailedError
from spark_jobs.common import silver_io
from spark_jobs.silver import transform_fx_rates

BRONZE_FX_SCHEMA = (
    "rate_date string, currency_from string, currency_to string, rate double, "
    "_corrupt_record string, _batch_date date, _ingested_at timestamp, _source_file string"
)
FRIDAY, SATURDAY, SUNDAY, MONDAY, TUESDAY = (
    "2026-01-02",
    "2026-01-03",
    "2026-01-04",
    "2026-01-05",
    "2026-01-06",
)


def _rates(factor: float) -> dict[tuple[str, str], float]:
    base = {("EUR", "USD"): 1.10, ("EUR", "CZK"): 25.0, ("USD", "CZK"): 22.7}
    rates = {}
    for (cur_from, cur_to), rate in base.items():
        rates[(cur_from, cur_to)] = round(rate * factor, 6)
        rates[(cur_to, cur_from)] = round(1 / (rate * factor), 6)
    return rates


def _write_bronze_fx(spark, root: str, day: str, rates: dict, extra_rows: tuple = ()) -> None:
    rows = [
        (
            day,
            cur_from,
            cur_to,
            rate,
            None,
            date.fromisoformat(day),
            datetime(2026, 1, 1),
            f"file:///landing/fx_rates/date={day}/part-000.json",
        )
        for (cur_from, cur_to), rate in rates.items()
    ]
    df = spark.createDataFrame(rows + list(extra_rows), BRONZE_FX_SCHEMA)
    silver_io.write_batch_partition(df, silver_io.bronze_path(root, "fx_rates"), day)


def _silver(spark, root: str):
    return spark.read.format("delta").load(silver_io.silver_path(root, "silver_fx_rates_daily"))


def test_weekend_rates_are_forward_filled_and_rerun_is_idempotent(spark, tmp_path) -> None:
    root = str(tmp_path / "lakehouse")
    _write_bronze_fx(spark, root, FRIDAY, _rates(1.0))
    _write_bronze_fx(spark, root, MONDAY, _rates(1.02))

    for day in (FRIDAY, SATURDAY, SUNDAY, MONDAY, MONDAY):
        transform_fx_rates.run(spark, day, root, run_id=f"test-{day}")

    silver = _silver(spark, root)
    assert silver.count() == 4 * 6  # Fri..Mon x 6 pairs
    assert silver.filter("rate IS NULL").count() == 0
    assert silver.filter("is_forward_filled").count() == 2 * 6  # Sat + Sun

    eur_usd = {
        r["rate_date"].isoformat(): (r["rate"], r["source_rate_date"].isoformat())
        for r in silver.filter("currency_from = 'EUR' AND currency_to = 'USD'").collect()
    }
    assert eur_usd[SATURDAY] == (1.1, FRIDAY)
    assert eur_usd[SUNDAY] == (1.1, FRIDAY)
    assert eur_usd[MONDAY] == (round(1.1 * 1.02, 6), MONDAY)


def test_invalid_rows_are_quarantined_not_used(spark, tmp_path) -> None:
    root = str(tmp_path / "lakehouse")
    batch = date.fromisoformat(FRIDAY)
    bad_rows = (
        (FRIDAY, "EUR", "GBP", 0.85, None, batch, datetime(2026, 1, 1), "f"),
        ("not-a-date", "USD", "EUR", None, None, batch, datetime(2026, 1, 1), "f"),
    )
    _write_bronze_fx(spark, root, FRIDAY, _rates(1.0), extra_rows=bad_rows)

    counts = transform_fx_rates.run(spark, FRIDAY, root, run_id="test")
    assert counts == {"silver_fx_rates_daily": 6, "quarantined": 2}

    quarantine = spark.read.format("delta").load(silver_io.quarantine_path(root, "fx_rates"))
    reasons = sorted(sorted(r["dq_reasons"]) for r in quarantine.collect())
    assert reasons == [["invalid_currency_to"], ["invalid_rate", "invalid_rate_date"]]
    assert _silver(spark, root).filter("currency_to = 'GBP'").count() == 0


def test_missing_weekday_rates_fail_the_hard_gate(spark, tmp_path) -> None:
    root = str(tmp_path / "lakehouse")
    _write_bronze_fx(spark, root, MONDAY, _rates(1.0))

    with pytest.raises(DQGateFailedError, match="non_empty_partition"):
        transform_fx_rates.run(spark, TUESDAY, root, run_id="test")


def test_rerunning_an_older_batch_keeps_full_history(spark, tmp_path) -> None:
    root = str(tmp_path / "lakehouse")
    _write_bronze_fx(spark, root, FRIDAY, _rates(1.0))
    _write_bronze_fx(spark, root, MONDAY, _rates(1.02))

    transform_fx_rates.run(spark, MONDAY, root, run_id="latest")
    transform_fx_rates.run(spark, FRIDAY, root, run_id="rerun-old-day")

    assert _silver(spark, root).count() == 4 * 6  # spine still reaches Monday
