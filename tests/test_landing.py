"""Unit tests for the Landing Zone completeness check (`sense_landing_files`)."""

from __future__ import annotations

from pathlib import Path

from spark_jobs.common import landing

MONDAY, SATURDAY = "2026-01-05", "2026-01-10"


def _land(root: Path, batch_date: str) -> None:
    for relative in landing.expected_files(batch_date):
        path = root / relative
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text("x", encoding="utf-8")


def test_fx_rates_are_expected_only_on_weekdays() -> None:
    monday, saturday = landing.expected_files(MONDAY), landing.expected_files(SATURDAY)
    assert f"fx_rates/date={MONDAY}/part-000.json" in monday
    assert not any(path.startswith("fx_rates/") for path in saturday)
    assert len(monday) == len(saturday) + 1 == 9
    assert not any(path.startswith("employee_surveys/") for path in monday)  # optional


def test_complete_batch_has_nothing_missing(tmp_path: Path) -> None:
    _land(tmp_path, MONDAY)
    assert landing.missing_files(MONDAY, str(tmp_path)) == []


def test_absent_and_empty_files_are_reported(tmp_path: Path) -> None:
    _land(tmp_path, MONDAY)
    (tmp_path / f"timesheets/date={MONDAY}/part-000.parquet").unlink()
    (tmp_path / "clients/clients.csv").write_text("", encoding="utf-8")  # download in progress
    assert landing.missing_files(MONDAY, str(tmp_path)) == [
        "clients/clients.csv",
        f"timesheets/date={MONDAY}/part-000.parquet",
    ]
