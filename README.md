# CorpTech Enterprise Lakehouse & Medallion Pipeline

Apache Spark **Lakehouse** with a **Bronze → Silver → Gold** Medallion architecture on Delta Lake,
orchestrated by Airflow, guarded by persisted data-quality gates and served through a Streamlit
reporting layer (DuckDB `delta_scan`). Course project for FIS 4IT346 Big Data.

- **Assignment:** [`docs/STUDENT_ASSIGNMENT.md`](./docs/STUDENT_ASSIGNMENT.md)
- **Architecture & design decisions:** [`docs/architecture.md`](./docs/architecture.md)
- **Operations runbook (backfills, idempotency proof, troubleshooting):** [`docs/runbook.md`](./docs/runbook.md)
- **Data sanity checks & KPI glossary:** [`docs/SANITY_CHECKS.md`](./docs/SANITY_CHECKS.md)

**Stack:** Spark 3.5.5 (standalone) · Delta Lake 3.3.0 · Airflow 2.10.5 (LocalExecutor) ·
Streamlit + DuckDB · Spark MLlib · Docker Compose · uv / ruff / pytest

---

## Pipeline at a Glance

| Layer | What happens | Code |
| :--- | :--- | :--- |
| **Landing** | Daily partitions + snapshots downloaded from R2 and SHA-256 verified; Airflow sensor waits for the batch (weekday-only `fx_rates`) | `scripts/download_data.py`, `spark_jobs/common/landing.py` |
| **Bronze** | Lossless raw ingestion of 10 datasets, idempotent `replaceWhere` on `_batch_date` | `spark_jobs/bronze/` |
| **Silver** | Typing, EU dates, dedup, quarantine with reasons, FX calendar spine + LOCF, **SCD Type 2** employees, point-in-time joins, skew-mitigated CRM join | `spark_jobs/silver/` |
| **Gold** | 6 business marts + summary rebuilt from all Silver data with **write-audit-publish** (DQ before publish) | `spark_jobs/gold/` |
| **DQ** | Hard/soft checks persisted to `dq/dq_audit_results`; layer gates block the DAG on hard failures | `dq/`, `spark_jobs/dq_gate.py` |
| **Reporting** | Streamlit app with 4 views reading only Gold + DQ (+ quarantine counts) | `reporting/` |
| **Bonus** | Spark MLlib churn model (cross-validated ROC-AUC 0.77) shown in the HR view | `spark_jobs/ml/` |

Gold marts: `gold_project_profitability` (+ `_summary`), `gold_department_finance`,
`gold_client_engagement`, `gold_hr_enps_analytics`, `gold_hr_survey_comments`,
`gold_employee_churn_features`.

---

## Repository Layout

```text
big-data/
├── .github/workflows/ci.yml      # CI & security (uv, ruff, pytest, Gitleaks, Semgrep, Trivy)
├── docker/
│   ├── airflow/Dockerfile        # Airflow 2.10.5 + PySpark 3.5.5 + Delta JARs
│   ├── reporting/Dockerfile      # Streamlit + DuckDB (delta extension pre-installed)
│   └── spark/Dockerfile          # Spark 3.5.5 + Delta 3.3.0 + Hadoop-AWS JARs + numpy (MLlib)
├── docker-compose.yml            # Spark master/worker/history, Airflow, Postgres, Streamlit (+ MinIO profile)
├── pyproject.toml / uv.lock      # Dependencies, pytest & ruff config
├── .env.example                  # Environment template (R2 credentials, Spark tuning)
├── scripts/                      # download_data.{py,sh,ps1} - manifest-driven R2 downloader & verifier
├── dags/
│   └── medallion_daily_dag.py    # Daily DAG: sensor → Bronze → gate → Silver → gate → Gold → gate → reporting
├── spark_jobs/
│   ├── common/                   # SparkSession, Bronze/Silver/Gold I/O helpers, landing check
│   ├── bronze/                   # 5 ingestion jobs + run_bronze_range.py (backfill)
│   ├── silver/                   # 8 transforms + run_silver_range.py (backfill)
│   ├── gold/                     # 6 mart builders + run_gold_all.py
│   ├── ml/                       # train_churn_model.py (bonus, Spark MLlib)
│   ├── dq_gate.py                # Bronze / Silver / Gold DQ gates for Airflow
│   └── refresh_reporting_layer.py# Verifies reporting tables, writes reporting/last_refresh.json
├── dq/
│   ├── framework.py              # DQCheckResult, dq_audit_results writer, gate runner
│   └── checks.py                 # Reusable hard/soft check library
├── reporting/
│   ├── db.py                     # DuckDB delta_scan helpers (version-keyed cache)
│   └── app.py                    # Streamlit: Overview + 4 business & DQ views
├── tests/                        # PySpark unit tests for every layer, gates, landing, reporting refresh, ML
└── docs/                         # Assignment, architecture, runbook, sanity checks, Spark UI images
```

---

## Quickstart

### 1. Prerequisites
- **Docker Desktop** with **Docker Compose v2**
- *(Optional)* [`uv`](https://docs.astral.sh/uv/) for local linting (`uv run ruff check .`)

> **Windows:** Spark and pytest run inside the containers, so no local Hadoop `winutils.exe` or JVM is needed.

### 2. Configure & start the stack
```bash
cp .env.example .env          # fill in the R2_* variables from the instructor
docker compose up -d --build
```
The Lakehouse lives in the Docker volume `lakehouse-data` (mounted at `/opt/workspace/lakehouse`),
which is much faster than a Windows bind mount.

### 3. Download & verify the landing data
200 development days (`2026-01-01` – `2026-07-19`); a 70-day holdout (`2026-07-20` – `2026-09-27`)
is reserved for grading.
```bash
./scripts/download_data.sh        # macOS / Linux / Git Bash
.\scripts\download_data.ps1       # Windows PowerShell
```

### 4. Run the pipeline
**Option A - Airflow (daily runs):** open <http://localhost:8080>, unpause `medallion_daily_pipeline`
and trigger a logical date, or backfill:
```bash
docker compose exec airflow-scheduler airflow dags backfill medallion_daily_pipeline \
  --start-date 2026-01-01 --end-date 2026-01-14
```

**Option B - fast full load (one SparkSession per layer, used for the 200 days):**
```bash
SUBMIT="docker compose exec -e SPARK_EVENT_LOG_DIR= spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 --executor-memory 8g --driver-memory 3g"
$SUBMIT spark_jobs/bronze/run_bronze_range.py --start-date 2026-01-01 --end-date 2026-07-19
$SUBMIT spark_jobs/silver/run_silver_range.py --start-date 2026-01-01 --end-date 2026-07-19
$SUBMIT spark_jobs/gold/run_gold_all.py --batch-date 2026-07-19
$SUBMIT spark_jobs/refresh_reporting_layer.py --batch-date 2026-07-19
$SUBMIT spark_jobs/ml/train_churn_model.py --batch-date 2026-07-19      # bonus
```
Durations, the holdout procedure and the idempotency proof are in the [runbook](./docs/runbook.md).

### 5. Open the reporting app
<http://localhost:8501> - Overview, **Finance & Profitability**, **HR, Attrition & eNPS** (incl. churn
model), **CRM Engagement**, **Pipeline & DQ Health**. After changing `reporting/*.py`, run
`docker compose restart reporting`.

### 6. Tests & lint
```bash
docker compose run --rm spark-master pytest -q     # full suite (~9 min)
uv run ruff check . && uv run ruff format --check .
docker compose exec airflow-scheduler airflow dags list-import-errors
```

---

## Local Service URLs

| Service | URL | Credentials |
| :--- | :--- | :--- |
| **Apache Airflow** | http://localhost:8080 | `admin` / `admin` |
| **Spark Master UI** | http://localhost:8081 | — |
| **Spark Worker UI** | http://localhost:8082 | — |
| **Spark History Server** | http://localhost:18080 | — |
| **Streamlit Reporting UI** | http://localhost:8501 | — |
| **MinIO Console** *(optional, `--profile minio`)* | http://localhost:9001 | `minioadmin` / `minioadmin` |

---

## CI & Security Checks

[`.github/workflows/ci.yml`](./.github/workflows/ci.yml) runs on pushes and pull requests to `main`
and `develop`:

| Job | Checks |
| :--- | :--- |
| **`lint-and-uv`** | `uv lock --check`, `uv sync --frozen --dev`, `ruff check .`, `ruff format --check .`, `bash -n scripts/download_data.sh`, `docker compose config --quiet` |
| **`unit-tests`** | `uv run pytest -v` on Python 3.11 + Temurin Java 17 |
| **`gitleaks`** | Full Git history secret scan ([`.gitleaks.toml`](./.gitleaks.toml)) |
| **`semgrep`** | OSS SAST across Python, Dockerfiles and Compose |
| **`trivy`** | `CRITICAL,HIGH` vulnerability, secret and IaC scans |

---

## Deliverables Map

| Assignment item | Where |
| :--- | :--- |
| Bronze ingestion (10 datasets, idempotent) | `spark_jobs/bronze/`, `tests/test_bronze_ingestion.py` |
| Silver: SCD2, dedup & quarantine, FX LOCF, EU dates, skew mitigation, surveys | `spark_jobs/silver/`, `tests/test_silver_*.py`, architecture §3-§5 |
| Gold marts | `spark_jobs/gold/`, `tests/test_gold_*.py`, architecture §2 |
| DQ framework, quarantine & gates | `dq/`, `spark_jobs/dq_gate.py`, architecture §6 |
| Orchestration (DAG, sensor, retries, backfill, idempotency) | `dags/medallion_daily_dag.py`, runbook §4-§5 |
| Reporting layer (4 views) | `reporting/`, architecture §7 |
| Bonus - churn model | `spark_jobs/ml/train_churn_model.py`, architecture §8 |