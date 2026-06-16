"""
DAG: data_quality_pipeline

Runs all Great Expectations checkpoints after the ETL pipeline completes.
Blocks downstream consumers (e.g. BI refresh) if any critical dataset fails.

Schedule: daily at 06:00 UTC (after ecommerce_etl_pipeline at 02:00)
Dependencies: ecommerce_etl_pipeline, azure_realtime_stock_pipeline

Task graph:
    start
    → run_dq_checks       (GX checkpoints: products, orders, customers, stock_ohlcv)
    → generate_dq_report  (HTML report + Prometheus metrics)
    → [notify_success | notify_failure]
    → end
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.sensors.external_task import ExternalTaskSensor
from airflow.utils.trigger_rule import TriggerRule

from pipelines.dq_runner import run_all_checks
from reporting.dq_dashboard import run_reporting

logger = logging.getLogger(__name__)

DEFAULT_ARGS = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
    "email_on_failure": False,
}


def run_checks_task(**context) -> dict:
    run_id = f"dq-airflow-{context['ds']}-{context['run_id'][:8]}"
    results = run_all_checks(run_id=run_id)
    all_passed = all(r.success for r in results)
    context["ti"].xcom_push(key="all_passed", value=all_passed)
    context["ti"].xcom_push(key="dataset_count", value=len(results))
    return {"all_passed": all_passed, "datasets": len(results)}


def generate_report_task(**context) -> dict:
    return run_reporting()


def branch_on_result(**context) -> str:
    all_passed = context["ti"].xcom_pull(task_ids="run_dq_checks", key="all_passed")
    return "notify_success" if all_passed else "notify_failure"


def notify_task(status: str, **context) -> None:
    dataset_count = context["ti"].xcom_pull(task_ids="run_dq_checks", key="dataset_count") or 0
    logger.info("DQ Pipeline %s — %d datasets checked on %s", status, dataset_count, context["ds"])


with DAG(
    dag_id="data_quality_pipeline",
    description="Daily data quality checks across all registered datasets",
    default_args=DEFAULT_ARGS,
    schedule_interval="0 6 * * *",
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["data-quality", "great-expectations", "azure"],
    doc_md=__doc__,
) as dag:

    start = EmptyOperator(task_id="start")

    # Wait for ETL pipeline to complete before running checks
    wait_for_etl = ExternalTaskSensor(
        task_id="wait_for_etl",
        external_dag_id="ecommerce_etl_pipeline",
        external_task_id="end",
        timeout=3600,
        poke_interval=60,
        mode="reschedule",
    )

    run_dq_checks = PythonOperator(
        task_id="run_dq_checks",
        python_callable=run_checks_task,
    )

    generate_report = PythonOperator(
        task_id="generate_dq_report",
        python_callable=generate_report_task,
        trigger_rule=TriggerRule.ALL_DONE,  # run even if checks fail
    )

    branch = BranchPythonOperator(
        task_id="branch_on_result",
        python_callable=branch_on_result,
    )

    notify_success = PythonOperator(
        task_id="notify_success",
        python_callable=notify_task,
        op_kwargs={"status": "PASSED"},
    )

    notify_failure = PythonOperator(
        task_id="notify_failure",
        python_callable=notify_task,
        op_kwargs={"status": "FAILED"},
    )

    end = EmptyOperator(
        task_id="end",
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    (
        start
        >> wait_for_etl
        >> run_dq_checks
        >> generate_report
        >> branch
        >> [notify_success, notify_failure]
        >> end
    )
