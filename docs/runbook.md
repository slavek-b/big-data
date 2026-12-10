# Operations Runbook

> **Instructions:** Keep this runbook up to date with your verified commands, backfill procedures, and troubleshooting notes.

---

## 1. Prerequisites & Environment Setup

- **Required:** Docker Desktop (with Docker Compose v2)
- **Optional (local linting / IDE support):** [`uv`](https://docs.astral.sh/uv/) (Python 3.11–3.12)

1. Create your local environment file from the template:
   ```bash
   cp .env.example .env
   ```
   *(On Linux/macOS, update `AIRFLOW_UID` in `.env` with `id -u` so container logs/outputs match your host user.)*

2. Build and start the local stack:
   ```bash
   docker compose up -d --build
   ```
   To include the optional local **MinIO** S3-compatible object store:
   ```bash
   docker compose --profile minio up -d --build
   ```

3. Verify all services are healthy:
   ```bash
   docker compose ps
   ```

---

## 2. Downloading & Verifying the Landing Dataset

Configure the Cloudflare R2 credentials provided by your instructor in `.env` (`R2_ACCOUNT_ID`, `R2_BUCKET_NAME`, `R2_PREFIX=course-2026`, `R2_STUDENT_ACCESS_KEY_ID`, `R2_STUDENT_SECRET_ACCESS_KEY`). The downloader reads `MANIFEST.sha256` under `R2_PREFIX`, downloads and verifies the ZIP archive, and extracts the 200-day dataset (`2026-01-01` – `2026-07-19`) into `./data/landing`.

### macOS / Linux / Git Bash
```bash
# Download & verify using MANIFEST.sha256 from Cloudflare R2 (.env)
./scripts/download_data.sh

# Force re-download if ./data/landing already exists
./scripts/download_data.sh --force

# Verify existing ./data/landing without re-downloading
./scripts/download_data.sh --verify-only
```

### Windows (PowerShell)
```powershell
# Download & verify using MANIFEST.sha256 from Cloudflare R2 (.env)
.\scripts\download_data.ps1

# Force re-download if .\data\landing already exists
.\scripts\download_data.ps1 -Force

# Verify existing .\data\landing without re-downloading
.\scripts\download_data.ps1 -VerifyOnly
```

### Inside the Spark Container (no local Python/uv required)
```bash
docker compose run --rm spark-master python3 /opt/workspace/scripts/download_data.py
```

---

## 3. Running Individual PySpark Jobs

Execute PySpark jobs inside the `spark-master` container against the local Spark cluster (or `local[*]`):

```bash
# Reference Bronze job (clients)
docker compose exec spark-master spark-submit \
  --master spark://spark-master:7077 \
  /opt/workspace/spark_jobs/bronze/ingest_clients.py \
  --batch-date 2026-01-01

# Reference Silver job (clients + quarantine + sample DQ audit)
docker compose exec spark-master spark-submit \
  --master spark://spark-master:7077 \
  /opt/workspace/spark_jobs/silver/transform_clients.py \
  --batch-date 2026-01-01
```

### Running Unit Tests
```bash
docker compose run --rm spark-master pytest -v
```

---

## 4. Daily Runs & Historical Backfills (Airflow)

1. Open the Airflow UI at `http://localhost:8080` (default credentials: `admin` / `admin`).
2. Unpause the `medallion_daily_pipeline` DAG.
3. Trigger a single logical date or run a backfill via CLI:

```bash
# Trigger a single batch date
docker compose exec airflow-scheduler airflow dags trigger medallion_daily_pipeline --logical-date 2026-01-01

# Airflow backfill (one DAG run per day, DQ gates included):
docker compose exec airflow-scheduler airflow dags backfill medallion_daily_pipeline \
  --start-date 2026-01-01 --end-date 2026-01-14
```

**Fast backfill (one SparkSession per layer, used for the 200-day load):**

```bash
docker compose exec -e SPARK_EVENT_LOG_DIR= spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 --executor-memory 8g --driver-memory 3g \
  /opt/workspace/spark_jobs/bronze/run_bronze_range.py --start-date 2026-01-01 --end-date 2026-07-19
docker compose exec -e SPARK_EVENT_LOG_DIR= spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 --executor-memory 8g --driver-memory 3g \
  /opt/workspace/spark_jobs/silver/run_silver_range.py --start-date 2026-01-01 --end-date 2026-07-19
docker compose exec -e SPARK_EVENT_LOG_DIR= spark-master /opt/spark/bin/spark-submit \
  --master spark://spark-master:7077 --executor-memory 8g --driver-memory 3g \
  /opt/workspace/spark_jobs/gold/run_gold_all.py --batch-date 2026-07-19
```

- **14-day slice:** same commands with `--end-date 2026-01-14` (Gold `--batch-date 2026-01-14`).
- **70-day holdout (2026-07-20 .. 2026-09-27):** same commands with the holdout range; FX and SCD2 are rebuilt
  from all Bronze history and Gold from all Silver data, so the holdout simply extends them.
- `-e SPARK_EVENT_LOG_DIR=` disables the Spark event log for long backfills (otherwise GBs of event files).

| Run | Range | Duration (measured) |
| :--- | :--- | :--- |
| Bronze backfill | 2026-01-01 .. 2026-01-14 | ≈ 4.5 min (≈ 19 s per day) |
| Bronze backfill | 2026-01-01 .. 2026-07-19 | ≈ 22 h on the Windows bind mount while the Silver backfill ran in parallel; estimated ≈ 1 h on the Docker volume (not re-measured) |
| Silver backfill | 2026-01-01 .. 2026-07-19 | ≈ 57 min (≈ 17 s per day) on the Docker volume; ≈ 24.7 h on the Windows bind mount |
| Gold (all 6 tables) | as of 2026-07-19 | ≈ 49 s |

**Tuning (`.env`):** `SPARK_WORKER_CORES=12`, `SPARK_WORKER_MEMORY=10G`, `SPARK_SHUFFLE_PARTITIONS=12`;
`spark-submit --executor-memory 8g --driver-memory 3g`.

---

## 5. Idempotency Verification Procedure

The check re-runs **every Bronze, Silver and Gold job for `2026-01-05`** on top of the fully loaded 200-day
Lakehouse and compares, for every Delta table under `bronze/`, `silver/`, `silver_quarantine/`, `gold/` and `dq/`,
the total row count and the row count of the `2026-01-05` partition (`_batch_date`, or `batch_date` for
`dq_audit_results`) before and after. Tables without a batch column (FX spine, SCD2, Gold marts) are compared on the
total only.

**Prerequisite:** every job must have run for the checked day at least once, otherwise its first DQ audit rows for that
day show up as a difference. The 200-day backfill builds dimensions and Gold only for its end date, so build Gold for
the checked day once before the check:

```powershell
docker compose exec -e SPARK_EVENT_LOG_DIR= spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 --executor-memory 8g --driver-memory 3g /opt/workspace/spark_jobs/gold/run_gold_all.py --batch-date 2026-01-05 --run-id idem
```

Check script (~3 minutes):

```powershell
@'
from spark_jobs.common.spark_session import get_spark_session
from spark_jobs.bronze import ingest_crm_surveys, ingest_finance, ingest_hr, ingest_reference
from spark_jobs.bronze.ingest_clients import ingest_clients
from spark_jobs.silver import (transform_crm_events, transform_employees_scd2, transform_fx_rates,
    transform_invoices_expenses, transform_reference, transform_surveys, transform_timesheets)
from spark_jobs.silver.transform_clients import transform_clients
from spark_jobs.gold.run_gold_all import GOLD_JOBS
import os
DAY = "2026-01-05"
root = "/opt/workspace/lakehouse"
spark = get_spark_session("idempotency-check")
spark.sparkContext.setLogLevel("ERROR")

def snapshot():
    counts = {}
    for zone in ("bronze", "silver", "silver_quarantine", "gold", "dq"):
        for t in sorted(os.listdir(f"{root}/{zone}")):
            df = spark.read.format("delta").load(f"{root}/{zone}/{t}")
            col = "batch_date" if zone == "dq" else "_batch_date"
            day = df.where(f"{col} = DATE'{DAY}'").count() if col in df.columns else None
            counts[f"{zone}/{t}"] = (df.count(), day)
    return counts

before = snapshot()
ingest_clients(spark, batch_date=DAY)
for job in (ingest_reference, ingest_hr, ingest_finance, ingest_crm_surveys):
    job.run(spark, DAY)
transform_clients(spark, DAY, None, "idem")
for job in (transform_reference, transform_fx_rates, transform_employees_scd2, transform_invoices_expenses,
            transform_timesheets, transform_surveys, transform_crm_events):
    job.run(spark, DAY, None, "idem")
for _, job in GOLD_JOBS:
    job(spark, DAY, None, "idem")
after = snapshot()

print(f"{'table':42s} {'total before':>12} {'total after':>12} {'day before':>10} {'day after':>10}  ok")
for key in before:
    (tb, db), (ta, da) = before[key], after[key]
    print(f"{key:42s} {tb:>12} {ta:>12} {str(db):>10} {str(da):>10}  {'OK' if (tb, db) == (ta, da) else 'DIFF'}")
print("ALL IDEMPOTENT" if before == after else "DIFFERENCES FOUND")
spark.stop()
'@ | docker compose exec -T -e SPARK_EVENT_LOG_DIR= spark-master python3 -
```

### First run (Bronze & Silver): one real defect found and fixed

| Table | Before | After | Explanation |
| :--- | ---: | ---: | :--- |
| `bronze/clients`, `projects`, `survey_questions` (+ their Silver tables) | day = 0 | day = 300 / 800 / 10 | **Expected.** Full-load tables keep their total row count; they only take the `_batch_date` of the latest run. |
| `dq/dq_audit_results` | 6,041 (day 30) | 6,061 (day 50) | **Expected, not duplicates.** The backfill builds the dimension jobs only for the end date, so their checks for `2026-01-05` (SCD2 7, FX 3 + Bronze FX 1, projects 4, survey_questions 3, clients 1, Bronze employees 1 = 20) were written for the first time. All 50 rows of the day carry the new `run_id`; the old ones were replaced. |
| `silver/silver_fx_rates_daily` | 1,200 | **1,188** | **Defect.** The spine ended at the latest *FX* batch (Friday `2026-07-17`; FX has no weekend batches) instead of the latest loaded day (Sunday `2026-07-19`), so re-running an older day dropped the trailing weekend (2 days × 6 pairs). **Fix:** the spine end is now the latest `_batch_date` across the daily Bronze tables (`latest_bronze_batch()` in `transform_fx_rates.py`). |

Full-load tables (`clients`, `projects`, `survey_questions`) always keep their total row count but take the
`_batch_date` of the latest run, so after ingesting any other day their "day" column differs once (seen again before
the final run, after Bronze had been ingested for another day in between). That is the documented full-load behaviour, not duplication.

### Final run (Bronze + Silver + Gold, after the fix): `ALL IDEMPOTENT`

```text
table                                      total before  total after day before  day after  ok
bronze/clients                                      300          300        300        300  OK
bronze/crm_events                                601497       601497       2985       2985  OK
bronze/employee_surveys                            2059         2059          0          0  OK
bronze/employees                                 240000       240000       1200       1200  OK
bronze/expenses                                  101491       101491        647        647  OK
bronze/fx_rates                                     852          852          6          6  OK
bronze/invoices                                   62480        62480        403        403  OK
bronze/projects                                     800          800        800        800  OK
bronze/survey_questions                              10           10         10         10  OK
bronze/timesheets                                507382       507382       3492       3492  OK
silver/silver_clients                               300          300        300        300  OK
silver/silver_crm_events                         601497       601497       2985       2985  OK
silver/silver_employees_scd2                       1399         1399       None       None  OK
silver/silver_expenses                            92264        92264        587        587  OK
silver/silver_fx_rates_daily                       1200         1200       None       None  OK
silver/silver_invoices                            61832        61832        401        401  OK
silver/silver_projects                              800          800        800        800  OK
silver/silver_survey_answers                      19431        19431          0          0  OK
silver/silver_survey_questions                       10           10         10         10  OK
silver/silver_survey_responses                     1954         1954          0          0  OK
silver/silver_timesheets                         370596       370596       2566       2566  OK
silver_quarantine/clients                             0            0          0          0  OK
silver_quarantine/crm_events                          0            0          0          0  OK
silver_quarantine/employees                           0            0          0          0  OK
silver_quarantine/expenses                         9227         9227         60         60  OK
silver_quarantine/fx_rates                            0            0          0          0  OK
silver_quarantine/invoices                          648          648          2          2  OK
silver_quarantine/projects                            0            0          0          0  OK
silver_quarantine/survey_answers                    109          109          0          0  OK
silver_quarantine/survey_questions                    0            0          0          0  OK
silver_quarantine/survey_responses                  105          105          0          0  OK
silver_quarantine/timesheets                     136786       136786        926        926  OK
gold/gold_client_engagement                      188326       188326       None       None  OK
gold/gold_department_finance                        294          294       None       None  OK
gold/gold_employee_churn_features                  1200         1200       None       None  OK
gold/gold_hr_enps_analytics                         174          174       None       None  OK
gold/gold_project_profitability                    5600         5600       None       None  OK
gold/gold_project_profitability_summary             800          800       None       None  OK
dq/dq_audit_results                                6137         6137         88         88  OK
ALL IDEMPOTENT
```

**Why it holds:** daily tables are written with Delta `replaceWhere` on their `_batch_date` partition; full loads,
dimensions (FX spine, SCD2) and Gold marts are full overwrites rebuilt from **all** available upstream history;
deduplication uses deterministic window ordering; and `dq_audit_results` replaces its records per
`(batch_date, layer, table_name)`.

---

## 6. Service Web UIs

| Service | URL | Notes |
| :--- | :--- | :--- |
| **Apache Airflow** | `http://localhost:8080` | Default login: `admin` / `admin` |
| **Spark Master UI** | `http://localhost:8081` | Cluster workers & active applications |
| **Spark Worker UI** | `http://localhost:8082` | Worker executors & logs |
| **Spark History Server** | `http://localhost:18080` | Completed job stages & skew inspection |
| **Streamlit Reporting App** | `http://localhost:8501` | Reads Gold & DQ tables via DuckDB |
| **MinIO Console** *(optional profile)* | `http://localhost:9001` | Default login: `minioadmin` / `minioadmin` |

---

## 7. Troubleshooting & Resetting State

- **Clean Lakehouse Outputs (keep downloaded `./data/landing`):** the Lakehouse is the Docker volume `lakehouse-data`:
  ```bash
  docker compose down
  docker volume rm big-data_lakehouse-data
  docker compose up -d
  ```
- **Full Stack Reset (wipes Airflow Postgres metadata database):**
  ```bash
  docker compose down -v
  docker compose up -d --build
  ```
- **R2 download fails with `NoSuchKey`:** set `R2_PREFIX=course-2026/archives` in `.env`.
- **`spark-submit: executable file not found` in `spark-master`:** use `/opt/spark/bin/spark-submit` (the Spark image does not put it on `PATH`; the Airflow image does).
- **Docker build fails with `curl: (56) ... unexpected eof`:** network drop while downloading JARs; re-run `docker compose up -d --build` (finished layers are cached).
- **Very slow Delta writes on Windows:** a bind-mounted `./lakehouse` was ~20× slower (many small Delta files); the Lakehouse now lives in the named volume `lakehouse-data`.
- **Spark event log grows to GBs during backfills:** run long backfills with `-e SPARK_EVENT_LOG_DIR=`.
- **`WARN ... No more replicas available for rdd_...`:** an executor was lost (e.g. the PC went to sleep); harmless after the job finishes, but disable sleep for long backfills.
- **Data volumes differ from SANITY_CHECKS.md:** the delivered dataset has ~2× more duplicates/anomalies; distinct business keys match exactly (33,051 `ts_id`, 6,552 `exp_id`, 746 `survey_id`).
- **Weekend `fx_rates`:** no Bronze partition on Sat/Sun is expected; Silver forward-fills and the Bronze gate allows empty weekends.
- **`dq_silver_gate` reports dimension tables as missing for an old backfilled day:** `run_silver_range.py` builds dimensions only for its end date; gate days that ran through the DAG (or re-run the day).
- **Gold reconciliation fails by a few EUR:** row-level rounding; the tolerance is 1 cent per Gold row (a real data loss shows up as thousands of EUR).
