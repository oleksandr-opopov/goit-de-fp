"""Airflow DAG: landing -> bronze -> silver -> gold.

Три задачі SparkSubmitOperator запускаються послідовно. Файли-джоби лежать поруч із DAG.
"""
from datetime import datetime
from pathlib import Path

from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

DAGS_DIR = Path(__file__).resolve().parent

dag = DAG(
    dag_id="oleksandr_popov_final_project_part2",
    start_date=datetime(2026, 1, 1),
    schedule=None,  # запуск вручну
    catchup=False,
    tags=["final-project", "data-lake"],
)

# Крок 1: landing -> bronze.
landing_to_bronze = SparkSubmitOperator(
    application=str(DAGS_DIR / "landing_to_bronze.py"),
    task_id="landing_to_bronze",
    conn_id="spark-default",
    verbose=1,
    dag=dag,
)

# Крок 2: bronze -> silver.
bronze_to_silver = SparkSubmitOperator(
    application=str(DAGS_DIR / "bronze_to_silver.py"),
    task_id="bronze_to_silver",
    conn_id="spark-default",
    verbose=1,
    dag=dag,
)

# Крок 3: silver -> gold.
silver_to_gold = SparkSubmitOperator(
    application=str(DAGS_DIR / "silver_to_gold.py"),
    task_id="silver_to_gold",
    conn_id="spark-default",
    verbose=1,
    dag=dag,
)

# Порядок виконання: 1 -> 2 -> 3.
landing_to_bronze >> bronze_to_silver >> silver_to_gold
