"""Частина 2. Batch Data Lake: landing_to_bronze -> bronze_to_silver -> silver_to_gold.

Кожна Spark job запускається через SparkSubmitOperator з підключенням spark-default.
"""
import os
from datetime import datetime

from airflow import DAG
from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator

# Spark jobs лежать поруч із цим DAG-файлом
JOBS_DIR = os.path.dirname(os.path.abspath(__file__))

with DAG(
    dag_id="polina_dyka_fp_batch_datalake",
    start_date=datetime(2026, 11, 1),
    schedule=None,
    catchup=False,
    tags=["polina_dyka", "final_project"],
) as dag:

    # 1. Landing -> Bronze: csv з FTP -> parquet у bronze/{table}
    landing_to_bronze = SparkSubmitOperator(
        task_id="landing_to_bronze",
        application=os.path.join(JOBS_DIR, "landing_to_bronze.py"),
        conn_id="spark-default",
        verbose=1,
    )

    # 2. Bronze -> Silver: чистка тексту + дедублікація -> silver/{table}
    bronze_to_silver = SparkSubmitOperator(
        task_id="bronze_to_silver",
        application=os.path.join(JOBS_DIR, "bronze_to_silver.py"),
        conn_id="spark-default",
        verbose=1,
    )

    # 3. Silver -> Gold: join + середні зріст і вага -> gold/avg_stats
    silver_to_gold = SparkSubmitOperator(
        task_id="silver_to_gold",
        application=os.path.join(JOBS_DIR, "silver_to_gold.py"),
        conn_id="spark-default",
        verbose=1,
    )

    landing_to_bronze >> bronze_to_silver >> silver_to_gold
