"""Airflow 3 DAG: landing -> bronze (ingest) -> silver і gold (dbt build).

Ingest і dbt виконуються в окремому venv (/opt/dbt-venv), щоб залежності Airflow не конфліктували з DuckDB і dbt.
"""
import os
from datetime import datetime

from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import DAG

PROJECT_DIR = os.getenv("PROJECT_DIR", "/opt/airflow")
DBT_DIR = f"{PROJECT_DIR}/dbt"
PYTHON = "/opt/dbt-venv/bin/python"
DBT = "/opt/dbt-venv/bin/dbt"

with DAG(
    dag_id="athlete_lake",
    schedule=None,
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["bonus", "dbt", "duckdb"],
) as dag:
    ingest = BashOperator(
        task_id="ingest_to_bronze",
        bash_command=f"{PYTHON} {PROJECT_DIR}/ingest/ingest.py",
    )

    dbt_build = BashOperator(
        task_id="dbt_build_silver_gold",
        bash_command=f"cd {DBT_DIR} && {DBT} build --profiles-dir {DBT_DIR} --target dev",
    )

    ingest >> dbt_build
