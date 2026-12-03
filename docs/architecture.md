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

    subgraph Gold["Gold (5 marts)"]
        G["gold_project_profitability, gold_department_finance,<br/>gold_client_engagement, gold_hr_enps_analytics,<br/>gold_employee_churn_features"]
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
| **Silver FX** | `lakehouse/silver/silver_fx_rates_daily` | None | Full rebuild from all Bronze FX rows ≤ `batch_date` (calendar spine × 6 pairs, LOCF via `last(rate, ignorenulls=True)`); order-independent and idempotent |
| **Silver SCD2** | `lakehouse/silver/silver_employees_scd2` | None | Full rebuild from all Bronze snapshots ≤ `batch_date` (see section 3); order-independent and idempotent |
| **Silver Facts** | `lakehouse/silver/{silver_invoices,silver_expenses,silver_timesheets,...}` | `_batch_date` | `replaceWhere _batch_date = <batch_date>` |
| **Silver Quarantine** | `lakehouse/silver_quarantine/<table>` | `_batch_date` | `replaceWhere _batch_date = <batch_date>` (an empty batch clears stale rows); rows carry `dq_reasons: array<string>` and `_quarantined_at` |
| **Gold** | `lakehouse/gold/<table>` | <!-- TODO --> | <!-- TODO --> |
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
| `employee_surveys` | `survey_id` | `size(dq_reasons) ASC, submitted_at ASC NULLS LAST, _source_file` | All 41 duplicates in the 14-day slice are exact copies (identical answers, score and timestamp), so the earliest valid submission is kept; superseded copies go to `silver_quarantine/survey_responses` as `duplicate_survey_id`. Answers are additionally unique per `(survey_id, question_id)` (`duplicate_answer`). |
| `invoices` | `inv_id` | `size(dq_reasons) ASC, issued_date ASC, _source_file` | Safety net only: no duplicate `inv_id` found in the data. |

---

## 5. Spark Shuffle Skew Analysis (`crm_events` — `VIP_CORP_001`)

`VIP_CORP_001` accounts for roughly **45%** of all `crm_events` rows, causing severe skew during distributed joins/aggregations against `silver_clients`.

<!-- TODO: Document:
1. Baseline skewed run behavior (what went wrong / long tail task durations).
2. Skew mitigation technique implemented (e.g., Broadcast Join, Spark AQE skew join, or Key Salting — explain why and include Spark configs/salting factor).
3. Before vs. After metrics from the Spark UI / Spark History Server (`http://localhost:18080`).
4. Embed or link Spark UI screenshots saved under `docs/images/` (do not commit huge binaries if avoidable; keep compressed PNGs small).
-->

### Before vs. After Skew Mitigation Metrics

| Metric | Unoptimized (Skewed Shuffle Join) | Optimized (Your Strategy) |
| :--- | :---: | :---: |
| **Strategy / Config** | Sort-Merge Join (default) | <!-- TODO --> |
| **Stage Duration** | <!-- TODO --> | <!-- TODO --> |
| **Max Task Duration vs. Median** | <!-- TODO --> | <!-- TODO --> |
| **Max Shuffle Read Size per Task** | <!-- TODO --> | <!-- TODO --> |
| **Spill (Memory / Disk)** | <!-- TODO --> | <!-- TODO --> |

### Spark UI Screenshots

<!-- TODO: Add screenshots showing stage task summary / event timeline before and after optimization. -->
- **Baseline (Skewed):** `<!-- TODO: add screenshot link -->`
- **Optimized:** `<!-- TODO: add screenshot link -->`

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
| Silver | `silver_invoices`, `silver_expenses` | `unique_inv_id`, `unique_exp_id` | `ERROR` | business key unique across the table | Fail task |
| Silver | `silver_invoices` | `orphan_invoice_rate` | `WARN` | ≤ 2 % of batch rows reference an unknown project (`left_anti` vs `silver_projects`) | Log; orphans quarantined |
| Silver | `silver_expenses` | `duplicate_rate` | `WARN` | ≤ 10 % of batch rows are superseded duplicates | Log; duplicates quarantined |
| Silver | all Silver tables | `quarantine_ratio_max_8pct` | `WARN` | rule failures / (valid + rule failures) ≤ 8 % (duplicates excluded) | Log |
| Bronze | `timesheets` | `non_empty_partition` | `ERROR` | > 0 rows in the `batch_date` partition | Fail task |
| Silver | `silver_timesheets` | `unique_ts_id` | `ERROR` | `ts_id` unique across the table | Fail task |
| Silver | `silver_timesheets` | `valid_keys_and_hours` | `ERROR` | no NULL `emp_id`/`project_id`, `0 < hours <= 24` in Silver | Fail task |
| Silver | `silver_timesheets` | `zombie_timesheet_count` | `WARN` | 0 entries with `work_date >= termination_date` of the SCD2 version valid on `work_date` | Log; rows quarantined as `post_termination` |
| Silver | `silver_timesheets` | `duplicate_rate` | `WARN` | ≤ 10 % superseded duplicates per batch | Log; duplicates quarantined |
| Silver | `silver_survey_responses` | `unique_survey_id` | `ERROR` | `survey_id` unique across the table | Fail task |
| Silver | `silver_survey_responses` | `invalid_enps_score_count` | `WARN` | 0 responses with `enps_score` outside 0–10 (kept with `has_valid_enps=false`, excluded from eNPS) | Log; Q01 answer quarantined |
| Silver | `silver_survey_responses` | `duplicate_rate` | `WARN` | ≤ 10 % duplicate submissions per batch | Log; duplicates quarantined |
| Silver | `silver_survey_answers` | `unique_survey_id_question_id` | `ERROR` | one answer per survey & question | Fail task |
| Silver | `silver_survey_answers` | `score_within_scale` | `ERROR` | `scale_min <= numeric_score <= scale_max` in Silver | Fail task |
| Silver | `silver_survey_answers` | `missing_written_comment_rate` | `WARN` | ≤ 2 % answers without a written comment | Log (`has_written_comment=false`, row kept) |
| <!-- TODO --> | `silver_crm_events`, Gold | <!-- TODO --> | <!-- TODO --> | <!-- TODO --> | <!-- TODO --> |

**Threshold justification:** 8 % quarantine ratio comes from the assignment; 2 % orphan rate is
about 2× the observed rate (43 / 4,445 ≈ 0.97 %); 10 % duplicate rate is slightly above the
observed average (639 / 7,191 ≈ 8.9 %), so only unusually bad days raise a `WARN`.

---

## 7. Orchestration & Reporting Layer Design

<!-- TODO: Summarize your Airflow DAG schedule, task dependencies, retry/timeout policies, Gold mart refresh pattern, and how DuckDB reads Delta tables in Streamlit. -->