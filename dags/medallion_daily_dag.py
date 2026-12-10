"""Parameterized daily Medallion Lakehouse DAG.

Landing sensor -> Bronze ingestion -> Bronze gate -> Silver transforms -> Silver gate ->
Gold marts -> Gold gate -> reporting refresh (dependency graph of
`docs/STUDENT_ASSIGNMENT.md`, Section 4.4). Every task is a spark-submit for `{{ ds }}`.
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.sensors.python import PythonSensor
from airflow.utils.task_group import TaskGroup

logger = logging.getLogger(__name__)

SPARK_SUBMIT = (
    'spark-submit --master "${SPARK_MASTER_URL:-spark://spark-master:7077}" '
    "/opt/workspace/spark_jobs"
)


def _on_task_failure(context: dict) -> None:
    """Log structured failure context for Airflow task alerts/troubleshooting."""
    ti = context.get("task_instance")
    exc = context.get("exception")
    logger.error(
        "Task failed: dag_id=%s task_id=%s logical_date=%s run_id=%s error=%s",
        getattr(ti, "dag_id", None),
        getattr(ti, "task_id", None),
        context.get("ds"),
        context.get("run_id"),
        exc,
    )

def _landing_files_ready(batch_date: str) -> bool:
    """PythonSensor callable: True once every mandatory Landing file of the batch exists."""
    from spark_jobs.common.landing import missing_files  # lazy: keeps DAG parsing light

    missing = missing_files(batch_date)
    if missing:
        logger.info("Waiting for %d landing file(s): %s", len(missing), ", ".join(missing))
    return not missing


def spark_task(task_id: str, script: str, with_run_id: bool = False) -> BashOperator:
    """BashOperator running a PySpark job for the DAG's logical date (`{{ ds }}`)."""
    command = f'{SPARK_SUBMIT}/{script} --batch-date "{{{{ ds }}}}"'
    if with_run_id:
        command += ' --run-id "{{ run_id }}"'
    return BashOperator(task_id=task_id, bash_command=command)


DEFAULT_ARGS = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=2),
    "execution_timeout": timedelta(minutes=30),
    "on_failure_callback": _on_task_failure,
}


with DAG(
    dag_id="medallion_daily_pipeline",
    description="Parameterized daily Medallion Lakehouse pipeline",
    default_args=DEFAULT_ARGS,
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["lakehouse", "medallion", "spark"],
) as dag:
    # Snapshots + daily partitions of the 5 daily datasets + weekday-only fx_rates.
    # Reschedule mode frees the worker slot between pokes; fails after 6 h without data.
    sense_landing_files = PythonSensor(
        task_id="sense_landing_files",
        python_callable=_landing_files_ready,
        op_kwargs={"batch_date": "{{ ds }}"},
        mode="reschedule",
        poke_interval=300,
        timeout=6 * 60 * 60,
        retries=0,
    )

    with TaskGroup(group_id="bronze_ingest") as bronze_ingest:
        ingest_clients = spark_task("ingest_clients", "bronze/ingest_clients.py")
        ingest_reference = spark_task("ingest_reference", "bronze/ingest_reference.py")
        ingest_hr = spark_task("ingest_hr", "bronze/ingest_hr.py")
        ingest_finance = spark_task("ingest_finance", "bronze/ingest_finance.py")
        ingest_crm_surveys = spark_task("ingest_crm_surveys", "bronze/ingest_crm_surveys.py")

    # Non-empty mandatory daily Bronze partitions (weekend fx_rates may be empty).
    dq_bronze_gate = spark_task("dq_bronze_gate", "dq_gate.py --layer bronze", with_run_id=True)

    with TaskGroup(group_id="silver_transform") as silver_transform:
        # Dimensions & FX rates
        transform_clients = spark_task(
            "transform_clients", "silver/transform_clients.py", with_run_id=True
        )
        # TODO: Replace placeholders with actual Silver PySpark tasks.
        transform_employees_scd2 = spark_task(
            "transform_employees_scd2", "silver/transform_employees_scd2.py", with_run_id=True
        )
        transform_fx_rates = spark_task(
            "transform_fx_rates", "silver/transform_fx_rates.py", with_run_id=True
        )
        transform_reference = spark_task(
            "transform_reference", "silver/transform_reference.py", with_run_id=True
        )
        # Facts & Surveys (depend on conformed dimensions / FX rates)
        transform_timesheets = spark_task(
            "transform_timesheets", "silver/transform_timesheets.py", with_run_id=True
        )
        transform_invoices_expenses = spark_task(
            "transform_invoices_expenses", "silver/transform_invoices_expenses.py", with_run_id=True
        )
        transform_crm_events = spark_task(
            "transform_crm_events", "silver/transform_crm_events.py", with_run_id=True
        )
        transform_surveys = spark_task(
            "transform_surveys", "silver/transform_surveys.py", with_run_id=True
        )

        transform_employees_scd2 >> [transform_timesheets, transform_surveys]
        transform_fx_rates >> transform_invoices_expenses
        transform_reference >> [
            transform_invoices_expenses,
            transform_timesheets,
            transform_surveys,
        ]
        transform_clients >> transform_crm_events

    # No hard FAIL in dq_audit_results (SCD2 overlaps, NULL EUR, keys...) & every table audited.
    dq_silver_gate = spark_task("dq_silver_gate", "dq_gate.py --layer silver")

    with TaskGroup(group_id="gold_marts") as gold_marts:
        # TODO: Replace placeholders with parallel Gold mart PySpark tasks.
        gold_project_profitability = spark_task(
            "gold_project_profitability", "gold/build_project_profitability.py", with_run_id=True
        )
        gold_department_finance = spark_task(
            "gold_department_finance", "gold/build_department_finance.py", with_run_id=True
        )
        gold_client_engagement = spark_task(
            "gold_client_engagement", "gold/build_client_engagement.py", with_run_id=True
        )
        gold_hr_enps_analytics = spark_task(
            "gold_hr_enps_analytics", "gold/build_hr_enps_analytics.py", with_run_id=True
        )
        gold_hr_survey_comments = spark_task(
            "gold_hr_survey_comments", "gold/build_hr_survey_comments.py", with_run_id=True
        )
        gold_employee_churn_features = spark_task(
            "gold_employee_churn_features",
            "gold/build_employee_churn_features.py",
            with_run_id=True,
        )

    # Schemas, non-null & unique grain, reconciliation with Silver, KPI sanity bounds.
    dq_gold_gate = spark_task("dq_gold_gate", "dq_gate.py --layer gold")

    # Every Gold mart & dq_audit_results non-empty -> writes reporting/last_refresh.json.
    refresh_reporting_layer = spark_task(
        "refresh_reporting_layer", "refresh_reporting_layer.py", with_run_id=True
    )

    (
        sense_landing_files
        >> bronze_ingest
        >> dq_bronze_gate
        >> silver_transform
        >> dq_silver_gate
        >> gold_marts
        >> dq_gold_gate
        >> refresh_reporting_layer
    )
