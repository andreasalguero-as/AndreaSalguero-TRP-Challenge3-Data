"""
nyc_taxi_pipeline.py
--------------------
Airflow DAG — NYC Yellow Taxi monthly batch pipeline.

Schedule  : 1st of every month at 06:00 UTC
Tasks     : extract → validate → transform → load → publish
Retries   : 3 attempts, 5-minute delay
Backfill  : safe (delete-then-insert per month partition)
Alerts    : on_failure_callback logs a 🚨 alert (swap for Slack/email)
"""

from __future__ import annotations

import logging
import os
import sys
from datetime import datetime, timedelta

from airflow import DAG
from airflow.models import Variable
from airflow.operators.python import PythonOperator, ShortCircuitOperator

# ── Make the modules/ folder importable ──────────────────────────────────────
# __file__ = <project>/dags/nyc_taxi_pipeline.py
# modules  = <project>/modules/
MODULES_DIR = os.path.join(os.path.dirname(__file__), "..", "modules")
sys.path.insert(0, os.path.abspath(MODULES_DIR))

from extract   import extract
from validate  import validate
from transform import transform
from load      import load
from publish   import publish

log = logging.getLogger(__name__)


# ── Helpers ───────────────────────────────────────────────────────────────────
def _ym(context) -> tuple[int, int]:
    """Return (year, month) from the DAG's logical execution date."""
    ld = context["logical_date"]
    return ld.year, ld.month


def _tmp_dir() -> str:
    """Temporary folder for inter-task parquet files."""
    try:
        data_dir = Variable.get("NYC_TAXI_DATA_DIR")
    except Exception:
        data_dir = os.path.join(os.path.dirname(__file__), "..", "data")
    path = os.path.join(data_dir, "tmp")
    os.makedirs(path, exist_ok=True)
    return path


# ── Already-loaded check ──────────────────────────────────────────────────────
def task_check_if_done(**context) -> bool:
    """
    ShortCircuitOperator: returns False (skip all downstream tasks) if
    this year/month partition already exists in the DB.
    Returns True to proceed normally if the partition is missing.
    """
    import sqlite3, os
    year, month = _ym(context)

    try:
        data_dir = Variable.get("NYC_TAXI_DATA_DIR")
    except Exception:
        data_dir = os.path.join(os.path.dirname(__file__), "..", "data")

    db_path = os.path.join(data_dir, "nyc_taxi.db")

    if not os.path.exists(db_path):
        log.info("DB not found — proceeding with pipeline.")
        return True

    conn  = sqlite3.connect(db_path)
    count = conn.execute(
        "SELECT COUNT(*) FROM fact_trips WHERE partition_year=? AND partition_month=?",
        (year, month),
    ).fetchone()[0]
    conn.close()

    if count > 0:
        log.info(
            "Partition %d-%02d already has %d rows — skipping pipeline.",
            year, month, count,
        )
        return False   # ShortCircuit: skip all downstream tasks

    log.info("Partition %d-%02d not found — proceeding.", year, month)
    return True


# ── Failure alert ─────────────────────────────────────────────────────────────
def on_failure_callback(context):
    """
    Fires automatically when any task fails.
    Replace the log line with a real Slack / email call for production.
    """
    log.error(
        "🚨 ALERT | DAG: %s | Task: %s | Date: %s | Error: %s",
        context["dag"].dag_id,
        context["task_instance"].task_id,
        context["logical_date"],
        context.get("exception", "unknown"),
    )
    # ── Slack stub (uncomment + add your webhook URL in Airflow Variables) ──
    # import requests, os
    # requests.post(
    #     Variable.get("SLACK_WEBHOOK_URL", default_var=""),
    #     json={"text": f"❌ {context['dag'].dag_id}.{context['task_instance'].task_id} failed"},
    # )


# ── Task callables ────────────────────────────────────────────────────────────
def task_extract(**context):
    year, month = _ym(context)
    path = extract(year, month)
    context["ti"].xcom_push(key="parquet_path", value=path)


def task_validate(**context):
    path = context["ti"].xcom_pull(task_ids="extract", key="parquet_path")
    validate(path)


def task_transform(**context):
    path        = context["ti"].xcom_pull(task_ids="extract", key="parquet_path")
    df_clean, agg = transform(path)

    year, month = _ym(context)
    tmp         = _tmp_dir()
    clean_path  = os.path.join(tmp, f"clean_{year}_{month:02d}.parquet")
    agg_path    = os.path.join(tmp, f"agg_{year}_{month:02d}.parquet")
    df_clean.to_parquet(clean_path, index=False)
    agg.to_parquet(agg_path, index=False)

    context["ti"].xcom_push(key="clean_path", value=clean_path)
    context["ti"].xcom_push(key="agg_path",   value=agg_path)


def task_load(**context):
    import pandas as pd
    clean_path = context["ti"].xcom_pull(task_ids="transform", key="clean_path")
    agg_path   = context["ti"].xcom_pull(task_ids="transform", key="agg_path")
    df_clean   = pd.read_parquet(clean_path)
    agg        = pd.read_parquet(agg_path)
    year, month = _ym(context)
    load(df_clean, agg, year, month)


def task_publish(**context):
    year, month = _ym(context)
    report_path = publish(year, month)
    log.info("Published report: %s", report_path)


# ── DAG ───────────────────────────────────────────────────────────────────────
default_args = {
    "owner":              "data-engineering",
    "depends_on_past":    False,
    "retries":            3,
    "retry_delay":        timedelta(minutes=5),
    "on_failure_callback": on_failure_callback,
    "email":              ["andrea.salguero.beltran@gmail.com"],   # ← where alerts are sent
    "email_on_failure":   True,
    "email_on_retry":     False,
}

with DAG(
    dag_id      = "nyc_taxi_pipeline",
    description = "Monthly ETL — NYC Yellow Taxi open data",
    start_date  = datetime(2023, 1, 1),   # backfill starts Jan 2023
    schedule    = "0 6 1 * *",            # 06:00 UTC on the 1st of every month
    default_args = default_args,
    catchup     = True,                   # enables backfilling
    max_active_runs = 1,                  # process one month at a time
    tags        = ["nyc-taxi", "etl", "monthly"],
) as dag:

    t_check     = ShortCircuitOperator(task_id="check_if_done", python_callable=task_check_if_done)
    t_extract   = PythonOperator(task_id="extract",   python_callable=task_extract)
    t_validate  = PythonOperator(task_id="validate",  python_callable=task_validate)
    t_transform = PythonOperator(task_id="transform", python_callable=task_transform)
    t_load      = PythonOperator(task_id="load",      python_callable=task_load)
    t_publish   = PythonOperator(task_id="publish",   python_callable=task_publish)

    t_check >> t_extract >> t_validate >> t_transform >> t_load >> t_publish
