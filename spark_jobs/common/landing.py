"""Landing Zone completeness check used by the Airflow `sense_landing_files` sensor.

Expected files for one batch date (layout written by `scripts/download_data.py`):
- daily partitions `<dataset>/date=<batch_date>/part-000.<ext>` for employees, timesheets,
  invoices, expenses and crm_events (every calendar day),
- `fx_rates/date=<batch_date>/part-000.json` on weekdays only (ECB publishes no weekend rates),
- full snapshots clients.csv, projects.csv and survey_questions.json.
`employee_surveys` is not checked: it only lands on pulse-wave days (optional in Bronze too).
A zero-byte file counts as missing (download still in progress / failed).
"""

from __future__ import annotations

from datetime import date
from pathlib import Path

from spark_jobs.common.spark_session import get_landing_root

DAILY_PARTITIONS = {
    "employees": "csv",
    "timesheets": "parquet",
    "invoices": "jsonl",
    "expenses": "csv",
    "crm_events": "jsonl",
}
WEEKDAY_PARTITIONS = {"fx_rates": "json"}
SNAPSHOT_FILES = (
    "clients/clients.csv",
    "projects/projects.csv",
    "survey_questions/survey_questions.json",
)


def expected_files(batch_date: str) -> list[str]:
    """Landing-relative paths that must exist before the Bronze ingestion of `batch_date`."""
    day = date.fromisoformat(batch_date)
    partitions = dict(DAILY_PARTITIONS)
    if day.weekday() < 5:
        partitions.update(WEEKDAY_PARTITIONS)
    daily = [f"{name}/date={batch_date}/part-000.{ext}" for name, ext in partitions.items()]
    return [*SNAPSHOT_FILES, *daily]


def missing_files(batch_date: str, landing_root: str | None = None) -> list[str]:
    """Expected files that do not exist yet or are empty."""
    root = Path(get_landing_root(landing_root))
    missing = []
    for relative in expected_files(batch_date):
        path = root / relative
        if not path.is_file() or path.stat().st_size == 0:
            missing.append(relative)
    return missing
