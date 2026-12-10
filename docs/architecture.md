# Lakehouse Architecture Design Document

> **Instructions:** Complete each section below as you design and build your Medallion Lakehouse pipeline. Replace all `<!-- TODO: ... -->` placeholders with your concrete implementation choices, schema conventions, and Spark UI evidence. Refer to [`STUDENT_ASSIGNMENT.md`](./STUDENT_ASSIGNMENT.md) and [`SANITY_CHECKS.md`](./SANITY_CHECKS.md) for requirements.

---

## 1. System & Medallion Architecture Diagram

```mermaid
flowchart LR
    subgraph Landing["Landing Zone (./data/landing)"]
        L1["clients / projects / survey_questions<br/>(full load)"]
        L2["employees / timesheets / fx_rates / invoices<br/>expenses / crm_events / employee_surveys<br/>(daily, date=YYYY-MM-DD)"]
    end

    subgraph Bronze["Bronze (Delta, raw + _batch_date/_ingested_at/_source_file)"]
        B["10 tables: clients, projects, survey_questions, employees, timesheets,<br/>fx_rates, invoices, expenses, crm_events, employee_surveys"]
    end

    subgraph Silver["Silver (Delta, cleansed & conformed)"]
        S1["Dimensions: silver_clients, silver_projects, silver_survey_questions,<br/>silver_employees_scd2 (SCD2), silver_fx_rates_daily (spine + LOCF)"]
        S2["Facts: silver_timesheets, silver_invoices, silver_expenses,<br/>silver_crm_events, silver_survey_responses, silver_survey_answers"]
    end

    Q["silver_quarantine/* (dq_reasons)"]
    A[("dq/dq_audit_results")]

    subgraph Gold["Gold (6 marts)"]
        G["gold_project_profitability, gold_department_finance,<br/>gold_client_engagement, gold_hr_enps_analytics,<br/>gold_hr_survey_comments, gold_employee_churn_features"]
    end

    R["Streamlit + DuckDB (delta_scan)"]
    AF{{"Airflow DAG medallion_daily_pipeline ({{ ds }})"}}

    L1 --> B
    L2 --> B
    B --> DQB{"DQ Bronze Gate"} --> S1 --> S2
    S1 -. invalid rows .-> Q
    S2 -. invalid rows / duplicates .-> Q
    S2 --> DQS{"DQ Silver Gate"} --> G --> DQG{"DQ Gold Gate"} --> R
    DQB -.-> A
    DQS -.-> A
    DQG -.-> A
    A --> R
    AF -. orchestrates .-> B
    AF -. orchestrates .-> S1
    AF -. orchestrates .-> G
```

---

## 2. Storage Format & Partitioning Strategy

All layers are stored as **Delta Lake 3.3** tables under `LAKEHOUSE_ROOT` (`/opt/workspace/lakehouse`).
Every write is idempotent: re-running the same `batch_date` replaces data instead of appending it.
Shared write helpers live in `spark_jobs/common/bronze_io.py` and `spark_jobs/common/silver_io.py`.

| Layer | Path Pattern | Partition Column(s) | Write / Idempotency Strategy |
| :--- | :--- | :--- | :--- |
| **Bronze (Full Load)** | `lakehouse/bronze/{clients,projects,survey_questions}` | None | Overwrite snapshot (previous versions kept by Delta time travel) |
| **Bronze (Daily Batch)** | `lakehouse/bronze/<table>` | `_batch_date` | `replaceWhere _batch_date = <batch_date>` (overwrites one partition only). Missing weekend `fx_rates` and non-wave `employee_surveys` files are skipped; a missing mandatory file fails the task. Raw values are kept lossless (CSV as strings, raw date strings, raw JSON `payload` / `answers`, PERMISSIVE parsing with `_corrupt_record`). |
| **Silver Dimensions** | `lakehouse/silver/{silver_clients,silver_projects,silver_survey_questions}` | None | Full overwrite (full-load sources) |
| **Silver FX** | `lakehouse/silver/silver_fx_rates_daily` | None | Full rebuild from **all available** Bronze FX rows; spine runs to `max(batch_date, latest Bronze batch)` (calendar × 6 pairs, LOCF via `last(rate, ignorenulls=True)`). Re-running an older `batch_date` never truncates history → idempotent and order-independent |
| **Silver SCD2** | `lakehouse/silver/silver_employees_scd2` | None | Full rebuild from **all available** Bronze snapshots (see section 3); re-running an older `batch_date` gives the identical history |
| **Silver Facts** | `lakehouse/silver/{silver_invoices,silver_expenses,silver_timesheets,...}` | `_batch_date` | `replaceWhere _batch_date = <batch_date>` |
| **Silver Quarantine** | `lakehouse/silver_quarantine/<table>` | `_batch_date` | `replaceWhere _batch_date = <batch_date>` (an empty batch clears stale rows); rows carry `dq_reasons: array<string>` and `_quarantined_at` |
| **Gold** | `lakehouse/gold/<table>` (7 tables: 6 marts + `gold_project_profitability_summary`) | None (largest mart ≈ 188k rows) | Full overwrite rebuilt from **all** Silver data via `gold_io.publish_gold_table` (**write-audit-publish**): schema, grain and reconciliation checks run *before* the write, so a failed hard check keeps the previous valid version live. `batch_date` only keys the DQ audit rows → re-running any day produces identical marts (all 6 rebuild in ≈ 49 s with `run_gold_all.py`) |
| **DQ Audit** | `lakehouse/dq/dq_audit_results` | `batch_date` | Delete `(batch_date, layer, table_name)` + append (one write per job) |

**Backfill rule:** dimensions that are rebuilt in full (FX, SCD2) can be built once up to the last
date; daily facts are then processed day by day. The result is identical to a strictly sequential
daily run because LOCF only looks backwards and closed SCD2 intervals never change afterwards.

---

## 3. SCD Type 2 Design (`silver_employees_scd2`)

- **Rebuild strategy:** `silver_employees_scd2` is fully rebuilt on every run from all Bronze
  `employees` snapshots with `_batch_date <= batch_date` (≈1,200 rows/day). This makes the table
  idempotent and independent of run order (backfills and re-runs give identical history).
- **Tracked attributes:** `department`, `role`, `hourly_rate_eur`, `is_active`,
  `termination_date`, `churn_type` (required) **+ `seniority_level`** (needed for the
  point-in-time `(department, seniority_level)` peer group of `compa_ratio`).
- **Change detection:** SHA-256 hash of the tracked attributes compared with the previous valid
  snapshot via `lag()`. Consecutive snapshots with an identical hash are collapsed into one
  version; A → B → A produces three versions. Non-tracked columns are taken from the snapshot
  that opens the version.
- **Invalid snapshots:** rows failing DQ rules go to `silver_quarantine/employees` and are skipped
  in the history, so the previous version simply continues.
- **Interval Convention:** Closed `[valid_from, valid_to]`; `valid_to` = day before the next
  version's `valid_from`.
- **Open-End Sentinel:** `valid_to = 9999-12-31` and `is_current = true` for the latest version.
- **Hard DQ checks:** unique `(emp_id, valid_from)`, no overlapping intervals, exactly one
  current version per `emp_id`, non-NULL `hourly_rate_eur`.
- **Point-in-Time Join Condition:**
  ```sql
  SELECT ts.*, e.hourly_rate_eur, e.department
  FROM silver_timesheets ts
  JOIN silver_employees_scd2 e
    ON ts.emp_id = e.emp_id
   AND ts.work_date BETWEEN e.valid_from AND e.valid_to
  ```

**Evidence (14-day slice, `batch_date = 2026-01-14`):** 1,204 versions for 1,200 employees,
1,200 current versions, 4 employees with changes, all hard checks `PASS`.

| emp_id | version | valid_from | valid_to | department | role | hourly_rate_eur |
| :--- | :---: | :--- | :--- | :--- | :--- | ---: |
| EMP_0496 | 1 | 2026-01-01 | 2026-01-02 | Consulting | Solutions Consultant | 48.79 |
| EMP_0496 | 2 | 2026-01-03 | 9999-12-31 | Consulting | Solutions Consultant | 54.17 |
| EMP_0837 | 1 | 2026-01-01 | 2026-01-03 | Engineering | QA Engineer | 39.81 |
| EMP_0837 | 2 | 2026-01-04 | 9999-12-31 | Finance | FP&A Specialist | 39.81 |

---

## 4. Near-Duplicate Tie-Breaker Policy

Duplicates are resolved per business key with `Window.partitionBy(<key>).orderBy(...)` and
`row_number() = 1` (helper `silver_io.flag_duplicates`). The ordering always starts with
`size(dq_reasons) ASC`, so a valid row wins over an invalid one, and then uses **business values
only** (never `_ingested_at`, which changes on every run). The same row is therefore selected on
every re-run. Superseded rows are not dropped silently: they are written to
`silver_quarantine/<table>` with a `duplicate_<key>` reason.

Verified on the 14-day slice: duplicates never span more than one `_batch_date`, so deduplication
inside a single daily batch is sufficient.

| Dataset | Business Key | Tie-Breaker Ordering Rule | Rationale |
| :--- | :--- | :--- | :--- |
| `timesheets` | `ts_id` | `size(dq_reasons) ASC, hours ASC NULLS LAST, project_id ASC NULLS LAST, _source_file` | Valid rows win, so a duplicate with `hours <= 0` / `> 24` never beats a valid copy. For near-duplicates (1,700 groups where only `hours` differs) the lowest hours are kept (conservative labour cost, same rule as expenses). Superseded rows are kept in `silver_quarantine/timesheets` as `duplicate_ts_id`. |
| `expenses` | `exp_id` | `size(dq_reasons) ASC, amount ASC NULLS LAST, _source_file` | Valid rows win over invalid ones; for near-duplicates (only `amount` differs) the lowest amount is kept (conservative cost). Exact duplicates are identical, so any pick gives the same result. 639 superseded rows (14 days) are kept in `silver_quarantine/expenses` as `duplicate_exp_id`. |
| `employee_surveys` | `survey_id` | `size(dq_reasons) ASC, submitted_at ASC NULLS LAST, _source_file` | All 41 duplicates in the 14-day slice are exact copies (identical answers, score and timestamp), so the earliest valid submission is kept; superseded copies go to `silver_quarantine/survey_responses` as `duplicate_survey_id`. Answers are additionally unique per `(survey_id, question_id)` (`duplicate_answer`). |
| `invoices` | `inv_id` | `size(dq_reasons) ASC, issued_date ASC, _source_file` | Safety net only: no duplicate `inv_id` found in the data. |

---

## 5. Spark Shuffle Skew Analysis (`crm_events` — `VIP_CORP_001`)

`VIP_CORP_001` accounts for roughly **45%** of all `crm_events` rows, causing severe skew during distributed joins/aggregations against `silver_clients`.

**Setup:** `spark_jobs/silver/transform_crm_events.py --benchmark` joins **all Bronze CRM events
(200 days, 601,497 rows)** with `silver_clients` (300 rows) once per strategy inside one Spark
application (`silver-crm-events-benchmark`, History Server app `app-20261203123241-0053`),
writing to the `noop` sink. Each run has its own job group `crm_skew_<strategy>`;
`spark.sql.shuffle.partitions = 8`, 1 worker with 2 cores / 2 GB.

1. **Baseline (skewed):** broadcast disabled (`spark.sql.autoBroadcastJoinThreshold=-1`) and AQE
   disabled → sort-merge join. Spark hash-partitions on `client_id`, so every `VIP_CORP_001` row
   lands in the same shuffle partition: one of 8 reduce tasks reads **310,869 of 601,797 rows
   (52%)** — 7.8× the median task — and runs 2.6× longer (long-tail task).
2. **Mitigation implemented (production default): Broadcast Hash Join.** `silver_clients` has only
   300 rows, so `F.broadcast(clients)` ships it to every executor and the 600k events are never
   shuffled; the skewed stage disappears entirely.
   Two alternatives are implemented for comparison (`--skew-strategy`):
   - **AQE skew join** — `spark.sql.adaptive.skewJoin.enabled=true`,
     `skewedPartitionFactor=2`, `skewedPartitionThresholdInBytes=256KB`,
     `advisoryPartitionSizeInBytes=256KB` → Spark splits the oversized partition at runtime
     (8 → 14 balanced tasks).
   - **Key salting** — hot key `VIP_CORP_001` gets `salt = pmod(xxhash64(event_id), 8)`, its
     dimension row is replicated 8× (`explode(sequence(0, 7))`), join on `(client_id, _salt)`.
3. Broadcast is the default because the dimension is tiny; AQE is the fallback for a large
   dimension, salting is the manual technique when AQE is not available. All four strategies give
   identical results (unit test `test_all_skew_strategies_give_identical_results_and_restore_conf`).

### Before vs. After Skew Mitigation Metrics

| Metric | Unoptimized (Skewed Shuffle Join) | Optimized: Broadcast (default) | AQE skew join | Key salting (8) |
| :--- | :---: | :---: | :---: | :---: |
| **Strategy / Config** | Sort-Merge Join, broadcast & AQE off | `F.broadcast(silver_clients)` | AQE `skewJoin.enabled` | salt hot key ×8 |
| **Total benchmark time (join + noop write)** | 13.46 s | **9.81 s** (−27 %) | 10.47 s | 9.89 s |
| **Join stage / shuffle** | stage 20, 8 tasks, 20.46 MB shuffled | stage 26, **no shuffle of events** | stage 35, 14 tasks | stage 42, 8 tasks |
| **Max Task Duration vs. Median** | 228 ms vs 88 ms (**2.6×**) | 1,151 vs 1,142 ms (1.0×, scan + join) | 61 vs 40 ms (1.5×) | 216 vs 60 ms |
| **Max Shuffle Read Records per Task vs. Median** | **310,869** vs 39,794 (**7.8×**) | 0 (no shuffle) | 52,987 vs 49,166 (1.08×) | 131,113 vs 78,170 (1.7×) |
| **Max Shuffle Read Size per Task vs. Median** | **10.23 MB** vs 1.40 MB | 0 MB | 1.86 MB vs 1.62 MB | 4.71 MB vs 2.86 MB |
| **Spill (Memory / Disk)** | 0 / 0 | 0 / 0 | 0 / 0 | 0 / 0 |

Absolute differences are small because 600k rows is a small volume for Spark; the max/median
ratio of the baseline is the skew signal and grows linearly with data volume.

### Spark UI Screenshots

- **Baseline (Skewed), stage 20 – task summary:** ![Skewed sort-merge join](images/skew_none.png)
- **Baseline – task event timeline (long-tail task):** ![Skewed timeline](images/skew_none_timeline.png)
- **Baseline – physical plan (Exchange + SortMergeJoin):** ![Skewed plan](images/skew_none_plan.png)
- **Optimized – Broadcast Hash Join (no shuffle of events):** ![Broadcast join](images/skew_broadcast.png)
- **AQE skew join, stage 35:** ![AQE skew join](images/skew_aqe.png)
- **Key salting, stage 42:** ![Salting](images/skew_salting.png)

---


## 6. Data Quality & Quarantine Architecture

Checks live in `dq/checks.py` and return `DQCheckResult` records. Each Silver job writes all its
results to `dq/dq_audit_results` in one call and then calls `enforce_dq_gate`:
`ERROR` + failure → status `FAIL` → the task fails (Airflow retries, then stops the DAG run);
`WARN` + failure → status `WARN` → logged, pipeline continues.

**Quarantine routing:** every Silver job builds `dq_reasons` from explicit rules
(`silver_io.with_dq_reasons`). Rows with at least one reason go to `silver_quarantine/<table>`,
all other rows go to Silver — a row is never in both. Bronze rows with a non-NULL
`_corrupt_record` are quarantined automatically as `corrupt_record`.

| Layer | Table | Check Name | Severity | Rule / Threshold | Action on Failure |
| :--- | :--- | :--- | :---: | :--- | :--- |
| Silver | `silver_clients` | `not_null_client_id` | `ERROR` | `client_id IS NOT NULL` (reference sample) | Fail task |
| Bronze | `employees`, `invoices`, `expenses` | `non_empty_partition` | `ERROR` | > 0 rows in the `batch_date` partition | Fail task |
| Bronze | `fx_rates` | `non_empty_partition` | `ERROR` | > 0 rows on weekdays; weekends allowed empty | Fail task |
| Silver | `silver_fx_rates_daily` | `not_null_rate` | `ERROR` | 0 NULL rates after LOCF | Fail task |
| Silver | `silver_fx_rates_daily` | `unique_rate_date_currency_from_currency_to` | `ERROR` | one rate per day & pair | Fail task |
| Silver | `silver_projects` | `not_null_project_id`, `unique_project_id` | `ERROR` | PK not NULL and unique | Fail task |
| Silver | `silver_projects` | `unknown_client_id_rate` | `WARN` | 0 % projects with a client missing in `silver_clients` | Log |
| Silver | `silver_survey_questions` | `unique_question_id`, `expected_question_count` | `ERROR` | unique, exactly 10 valid questions | Fail task |
| Silver | `silver_employees_scd2` | `unique_emp_id_valid_from` | `ERROR` | unique `(emp_id, valid_from)` | Fail task |
| Silver | `silver_employees_scd2` | `scd2_no_overlapping_intervals` | `ERROR` | next `valid_from` > current `valid_to` | Fail task |
| Silver | `silver_employees_scd2` | `one_current_version_per_emp` | `ERROR` | exactly 1 `is_current` per `emp_id` | Fail task |
| Silver | `silver_employees_scd2` | `inactive_without_termination_date`, `active_with_termination_date` | `WARN` | consistency of current versions | Log |
| Silver | `silver_invoices`, `silver_expenses` | `zero_null_amount_eur` | `ERROR` | 0 NULL `amount_eur` after FX conversion | Fail task |
| Silver | `silver_invoices`, `silver_expenses` | `unique_inv_id`, `unique_exp_id` | `ERROR` | business key unique within the batch partition (global check once per backfill in `run_silver_range.py`) | Fail task |
| Silver | `silver_invoices` | `orphan_invoice_rate` | `WARN` | ≤ 2 % of batch rows reference an unknown project (`left_anti` vs `silver_projects`) | Log; orphans quarantined |
| Silver | `silver_expenses` | `duplicate_rate` | `WARN` | ≤ 10 % of batch rows are superseded duplicates | Log; duplicates quarantined |
| Silver | all Silver tables | `quarantine_ratio_max_8pct` | `WARN` | rule failures / (valid + rule failures) ≤ 8 % (duplicates excluded) | Log |
| Bronze | `timesheets` | `non_empty_partition` | `ERROR` | > 0 rows in the `batch_date` partition | Fail task |
| Silver | `silver_timesheets` | `unique_ts_id` | `ERROR` | `ts_id` unique within the batch partition (global check once per backfill in `run_silver_range.py`) | Fail task |
| Silver | `silver_timesheets` | `valid_keys_and_hours` | `ERROR` | no NULL `emp_id`/`project_id`, `0 < hours <= 24` in Silver | Fail task |
| Silver | `silver_timesheets` | `zombie_timesheet_count` | `WARN` | 0 entries with `work_date >= termination_date` of the SCD2 version valid on `work_date` | Log; rows quarantined as `post_termination` |
| Silver | `silver_timesheets` | `duplicate_rate` | `WARN` | ≤ 10 % superseded duplicates per batch | Log; duplicates quarantined |
| Silver | `silver_survey_responses` | `unique_survey_id` | `ERROR` | `survey_id` unique within the batch partition (global check once per backfill in `run_silver_range.py`) | Fail task |
| Silver | `silver_survey_responses` | `invalid_enps_score_count` | `WARN` | 0 responses with `enps_score` outside 0–10 (kept with `has_valid_enps=false`, excluded from eNPS) | Log; Q01 answer quarantined |
| Silver | `silver_survey_responses` | `duplicate_rate` | `WARN` | ≤ 10 % duplicate submissions per batch | Log; duplicates quarantined |
| Silver | `silver_survey_answers` | `unique_survey_id_question_id` | `ERROR` | one answer per survey & question | Fail task |
| Silver | `silver_survey_answers` | `score_within_scale` | `ERROR` | `scale_min <= numeric_score <= scale_max` in Silver | Fail task |
| Silver | `silver_survey_answers` | `missing_written_comment_rate` | `WARN` | ≤ 2 % answers without a written comment | Log (`has_written_comment=false`, row kept) |
| Bronze | `crm_events` | `non_empty_partition` | `ERROR` | > 0 rows in the `batch_date` partition | Fail task |
| Silver | `silver_crm_events` | `unique_event_id` | `ERROR` | `event_id` unique within the batch partition (global check once per backfill in `run_silver_range.py`) | Fail task |
| Silver | `silver_crm_events` | `enriched_tier_and_timestamp` | `ERROR` | no NULL `client_tier` / `event_ts` after the join | Fail task |
| Silver | `silver_crm_events` | `unknown_client_id_rate` | `WARN` | 0 events for clients missing in `silver_clients` | Log; rows quarantined |
| Silver | `silver_crm_events` | `vip_corp_001_event_share` | `WARN` | VIP share ≤ 60 % (observed ≈ 45 %) — skew monitoring metric | Log |
| Gold | all 6 Gold tables | `expected_schema` | `ERROR` | columns & Spark types match the mart's `SCHEMA` contract | Fail task, mart not published |
| Gold | all 6 Gold tables | `non_empty_table` | `ERROR` | ≥ 1 row | Fail task, mart not published |
| Gold | all 6 Gold tables | `not_null_<grain>` / `unique_<grain>` | `ERROR` | grain columns non-NULL and unique | Fail task, mart not published |
| Gold | `gold_project_profitability` | `timesheets_without_scd2_rate` | `ERROR` | every timesheet gets the hourly rate of the SCD2 version valid on `work_date` | Fail task |
| Gold | `gold_project_profitability` | `net_revenue_reconciles_with_silver`, `labor_cost_reconciles_with_silver` | `ERROR` | \|Gold − Silver\| ≤ 1 cent × Gold rows (row-level rounding) | Fail task |
| Gold | `gold_department_finance` | `total_expense_reconciles_with_silver` | `ERROR` | same tolerance | Fail task |
| Gold | `gold_department_finance` | `department_without_headcount` | `WARN` | 0 expense rows of departments without active employees | Log |
| Gold | `gold_department_finance` | `billable_utilization_above_150pct` | `WARN` | KPI sanity bound (observed 82–89 %) | Log |
| Gold | `gold_client_engagement` | `event_count_reconciles_with_silver` | `ERROR` | Σ `event_count` = Silver events exactly (601,497) | Fail task |
| Gold | `gold_client_engagement` | `arr_delta_reconciles_with_silver` | `ERROR` | Σ ARR delta equals Silver (rounding tolerance) | Fail task |
| Gold | `gold_hr_enps_analytics` | `respondents_reconcile_with_silver` | `ERROR` | Σ `respondent_count` = distinct `(emp_id, wave)` in Silver (1,954) | Fail task |
| Gold | `gold_hr_enps_analytics` | `enps_score_out_of_range` | `ERROR` | −100 ≤ eNPS ≤ 100 | Fail task |
| Gold | `gold_hr_enps_analytics` | `respondents_exceed_headcount` | `WARN` | 0 (1 observed: an employee changed group between `wave_start` and the answer) | Log |
| Gold | `gold_employee_churn_features` | `target_leak_terminated_before_snapshot` | `ERROR` | nobody terminated on/before the snapshot is in the population | Fail task |
| Gold | `gold_employee_churn_features` | `target_horizon_not_fully_observed` | `WARN` | the 90-day target horizon ends inside the loaded data | Log |
| Gold | `gold_employee_churn_features` | `compa_ratio_out_of_range` | `ERROR` | 0.2 ≤ `compa_ratio` ≤ 5 | Fail task |
| Gate | 6 mandatory daily Bronze tables | `dq_bronze_gate` (`non_empty_partition`) | `ERROR` | > 0 rows for `batch_date` (empty weekend `fx_rates` allowed) | Fail DAG run before Silver |
| Gate | `dq_audit_results` (bronze + silver) | `dq_silver_gate` | `ERROR` | no `ERROR` check with status `FAIL` and every expected Silver table has audit rows for `batch_date` | Fail DAG run before Gold |
| Gate | `dq_audit_results` (gold) | `dq_gold_gate` | `ERROR` | same for the 6 Gold tables | Fail DAG run before reporting |

**Threshold justification:** 8 % quarantine ratio comes from the assignment; 2 % orphan rate is
about 2× the observed rate (43 / 4,445 ≈ 0.97 %); 10 % duplicate rate is slightly above the
observed average (639 / 7,191 ≈ 8.9 %), so only unusually bad days raise a `WARN`.

---

## 7. Orchestration & Reporting Layer Design

### Airflow DAG `medallion_daily_pipeline` (`dags/medallion_daily_dag.py`)

- **Schedule:** `@daily`, `start_date = 2026-01-01`, `catchup=False`, `max_active_runs=1`.
  Every task receives the logical date as `--batch-date "{{ ds }}"` and the DAG run id as `--run-id "{{ run_id }}"`
  (written to `dq_audit_results`).
- **Retries & logging:** `retries=2`, `retry_delay=2 min`, `execution_timeout=30 min`, `on_failure_callback` logs
  `dag_id / task_id / logical_date / run_id / error`. Retries are safe because every write is idempotent.
- **Tasks:** each task is a `BashOperator` running `spark-submit` on the standalone cluster.

```text
sense_landing_files
  └─▶ bronze_ingest (parallel: clients, reference, hr, finance, crm_surveys)
        └─▶ dq_bronze_gate                  non-empty mandatory partitions (weekend FX allowed)
              └─▶ silver_transform
                    clients, reference, fx_rates, employees_scd2      (dimensions first)
                    → invoices_expenses (needs FX + projects), timesheets & surveys (need SCD2 + projects),
                      crm_events (needs clients)
                    └─▶ dq_silver_gate      no hard FAIL + every Silver table audited
                          └─▶ gold_marts (parallel, 6 tasks)
                                └─▶ dq_gold_gate
                                      └─▶ refresh_reporting_layer
```

- **Three levels of DQ enforcement:** (1) each job raises `DQGateFailedError` on its own hard failures;
  (2) Gold jobs validate *before* publishing (write-audit-publish); (3) the layer gates re-read `dq_audit_results`
  and also catch a table that was silently skipped (no audit rows).
- **Gold refresh pattern:** every Gold task rebuilds its mart in full from all Silver data (seconds at this volume),
  so a daily run, a re-run of an old date and a backfill all converge to the same marts.
- **Backfills:** either `airflow dags backfill` (one DAG run per day), or the faster one-session range scripts
  `run_bronze_range.py` → `run_silver_range.py` → `run_gold_all.py` (see runbook section 4).
- **Storage:** the Lakehouse lives in the Docker named volume `lakehouse-data` mounted at
  `/opt/workspace/lakehouse` in Spark, Airflow and (read-only) Streamlit — a Windows bind mount was ~20× slower
  for Delta's many small files.

### Reporting layer

- **Streamlit app** (`reporting/app.py`, service `reporting`, <http://localhost:8501>) reads only
  the Gold marts, `dq_audit_results` and the `silver_quarantine/*` row counts through DuckDB
  `delta_scan` (`reporting/db.py`). No Spark and no copy of the data.
- **Caching:** query results are cached with `st.cache_data`; the cache key contains the latest
  Delta version of each table, so a new commit shows up automatically ("Reload data" clears it).
- **`refresh_reporting_layer`** (last DAG task, after `dq_gold_gate`) verifies that every Gold mart
  and `dq_audit_results` exists and is non-empty, then writes `reporting/last_refresh.json`
  (batch date, run id, Delta version & rows per table), which is shown in the app sidebar.
- **Views:** 1. Finance & Project Profitability, 2. HR, Attrition & eNPS Pulse (written comments
  from the aggregated `gold_hr_survey_comments` mart - no employee ids), 3. CRM Client Engagement,
  4. Pipeline & Data Quality Health.

  ## 8. Bonus - churn model (Spark MLlib)

`spark_jobs/ml/train_churn_model.py` (offline job, not in the daily DAG) trains on
`gold_employee_churn_features`: label `churned_within_quarter` (40 of 1,200 employees left within
90 days after the Wave 1 snapshot 2026-01-17).

- **Features:** distance, compa_ratio, tenure, months since promotion, early timesheet behaviour,
  Wave 1 eNPS + Q02-Q10 (median-imputed inside the pipeline, `responded_wave1` flag), one-hot
  department / seniority / work mode. Ids, raw rates and target columns are excluded.
- **Evaluation:** deterministic stratified 5-fold CV; ROC-AUC / PR-AUC on pooled out-of-fold
  predictions (imputer and scaler are fitted per fold - no leakage).

| Model | ROC-AUC | PR-AUC (random = 0.033) |
| :--- | ---: | ---: |
| Logistic regression (L2) | 0.775 | 0.128 |
| Random forest (300 trees, depth 5) | 0.725 | 0.138 |

- **Top drivers** (both models agree on the first two): months since promotion (↑ risk),
  compa_ratio (↓ pay → ↑ risk), Q05 career growth, Wave 1 eNPS, Q02 work-life balance (lower
  scores → ↑ risk), onsite work mode (↑ risk).
- **Caveat:** only 40 positives - the metrics have wide confidence intervals; the model explains
  drivers rather than being a production scorer.
- Results are written to `gold/ml_churn_model_metrics` and `gold/ml_churn_feature_importance` and
  shown in the HR view of the Streamlit app.