"""
Airflow DAG for the climate-lakehouse pipeline.

Orchestrates the same four stages used by run_pipeline.py (ingest -> quality
gate -> transform/load -> query), but with scheduling, retries, and task-level
observability in the Airflow UI. The quality gate task is a hard dependency:
if it fails, transform never runs and the DAG shows a red failed task instead
of silently loading bad data.

To run this for real: `docker compose up` from the project root (spins up
Airflow standalone + this DAG, see README.md), then trigger
"climate_lakehouse_pipeline" from the Airflow UI at localhost:8080.
"""
from __future__ import annotations

import sys
from datetime import datetime, timedelta
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator

# Make src/ importable inside the Airflow worker
sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from src import ingest, quality_gate, transform, query  # noqa: E402

RAW_PATH = str(Path(__file__).resolve().parent.parent / "data" / "raw" / "climate_raw.csv")
LAKE_DIR = str(Path(__file__).resolve().parent.parent / "data" / "lake")

default_args = {
    "owner": "climate-lakehouse",
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}


def _ingest_task(**context):
    execution_date = context["ds"]
    # Pull a trailing 30-day window ending on the DAG's logical date --
    # swap for a real CDS API call by replacing ingest.run with
    # ingest.fetch_from_cds once ~/.cdsapirc is configured.
    end = execution_date
    start = (datetime.strptime(execution_date, "%Y-%m-%d") - timedelta(days=30)).strftime("%Y-%m-%d")
    ingest.run(start=start, end=end)


def _quality_gate_task(**context):
    # strict=True: raises on failure, which fails the Airflow task and
    # blocks the transform task from running on bad data.
    quality_gate.run(Path(RAW_PATH), strict=True)


def _transform_task(**context):
    transform.run(RAW_PATH, LAKE_DIR)


def _query_task(**context):
    for name in query.EXAMPLE_QUERIES:
        query.run_query(name)


with DAG(
    dag_id="climate_lakehouse_pipeline",
    description="Ingest climate data, validate quality, transform with PySpark, load to a partitioned Parquet lake",
    default_args=default_args,
    schedule="@daily",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["climate", "pyspark", "lakehouse"],
) as dag:

    ingest_op = PythonOperator(task_id="ingest", python_callable=_ingest_task)
    quality_gate_op = PythonOperator(task_id="quality_gate", python_callable=_quality_gate_task)
    transform_op = PythonOperator(task_id="transform_load", python_callable=_transform_task)
    query_op = PythonOperator(task_id="query_examples", python_callable=_query_task)

    ingest_op >> quality_gate_op >> transform_op >> query_op
