"""Airflow DAG (Cloud Composer-ready) that schedules the pipeline daily.

Local runs use run_pipeline.py, which calls the same task functions in the same order.
On GCP, the Spark step would run on Dataproc (DataprocSubmitJobOperator) instead of locally.
"""
from datetime import datetime, timedelta
import os, sys

from airflow import DAG
from airflow.operators.python import PythonOperator

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
from pipeline import tasks, quality  # noqa: E402

default_args = {"owner": "online-data-eng", "retries": 2, "retry_delay": timedelta(minutes=10)}


def _run(fn_name):
    def call(**_):
        con = tasks.connect()
        getattr(tasks, fn_name)(con)
    return call


def _quality(**_):
    con = tasks.connect()
    log = {"bronze_web_rows": con.execute("SELECT count(*) FROM bronze_web").fetchone()[0],
           "bronze_app_rows": con.execute("SELECT count(*) FROM bronze_app").fetchone()[0],
           "schema_drift": tasks.detect_app_schema_drift()}
    failed = [r for r in quality.run_checks(con, log) if r["status"] == "FAIL"]
    if failed:  # stop the DAG so bad data never reaches dashboards
        raise ValueError(f"quality gates failed: {failed}")


with DAG(
    dag_id="online_customer_journey",
    start_date=datetime(2026, 11, 1),
    schedule="0 6 * * *",
    catchup=False,
    default_args=default_args,
    tags=["online", "customer-data"],
) as dag:
    ingest_web = PythonOperator(task_id="ingest_web", python_callable=_run("ingest_web"))
    ingest_app = PythonOperator(task_id="ingest_app", python_callable=_run("ingest_app"))
    ingest_oms = PythonOperator(task_id="ingest_oms", python_callable=_run("ingest_oms"))
    silver_events = PythonOperator(task_id="build_silver_events", python_callable=_run("build_silver_events"))
    silver_orders = PythonOperator(task_id="build_silver_orders", python_callable=_run("build_silver_orders"))
    export_lake = PythonOperator(task_id="export_lake", python_callable=_run("export_lake"))
    gold = PythonOperator(task_id="build_gold", python_callable=_run("build_gold"))
    tag_health = PythonOperator(task_id="build_tag_health", python_callable=_run("build_tag_health"))
    quality_gates = PythonOperator(task_id="quality_gates", python_callable=_quality)

    [ingest_web, ingest_app] >> silver_events
    ingest_oms >> silver_orders
    [silver_events, silver_orders] >> gold >> tag_health >> quality_gates
    silver_events >> export_lake
