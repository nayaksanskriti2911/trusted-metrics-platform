"""Airflow DAG for the daily metrics run. NOT RUN in this repo (Airflow isn't installed in CI);
the same sequence runs locally via `python -m trusted_metrics.pipeline`.

Design choices:
  * one task group per contract file -> onboarding a feed = adding a YAML, no DAG edit
  * a sensor waits for the landing file until the freshness SLA, then the run soft-fails and alerts
  * publish tasks are idempotent (partition replace), so retries and backfills (`airflow dags backfill`)
    are safe; max_active_runs=1 keeps backfills from racing the daily run on the same table
  * health checks run after all feeds and page on-call only for leadership-facing feeds
"""
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.sensors.filesystem import FileSensor
from airflow.utils.task_group import TaskGroup

from trusted_metrics.contracts import load_all

LANDING = "/data/landing"

default_args = {
    "owner": "metrics-platform",
    "retries": 2,
    "retry_delay": timedelta(minutes=10),
    "retry_exponential_backoff": True,
}


def run_health_checks(ds, **_):
    from trusted_metrics import observability as obs
    from trusted_metrics.warehouse import connect_readonly
    con = connect_readonly()
    results = obs.run_checks(con, load_all(), ds, datetime.utcnow())
    alerts = obs.alerts(results)
    if alerts:
        # in production: post to the on-call channel / PagerDuty for leadership feeds
        raise RuntimeError("health check alerts:\n" + "\n".join(alerts))


with DAG(
    dag_id="trusted_metrics_daily",
    start_date=datetime(2026, 11, 1),
    schedule="0 1 * * *",
    catchup=True,
    max_active_runs=1,
    default_args=default_args,
    tags=["metrics", "leadership"],
) as dag:
    groups = []
    for name, contract in load_all().items():
        with TaskGroup(group_id=name) as tg:
            wait = FileSensor(
                task_id="wait_for_file",
                filepath=f"{LANDING}/{name}/ds={{{{ ds }}}}.csv",
                poke_interval=600,
                timeout=contract.freshness_hours * 3600,
                mode="reschedule",
                soft_fail=True,
            )
            publish = SparkSubmitOperator(
                task_id="write_audit_publish",
                application="jobs/publish_partition_spark.py",
                application_args=["--feed", name, "--ds", "{{ ds }}", "--landing", LANDING],
            )
            wait >> publish
        groups.append(tg)

    health = PythonOperator(task_id="health_checks", python_callable=run_health_checks, trigger_rule="all_done")
    groups >> health
