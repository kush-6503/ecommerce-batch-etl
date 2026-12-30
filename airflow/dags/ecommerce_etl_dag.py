"""Daily Airflow DAG for the e-commerce ETL portfolio project."""
from __future__ import annotations
from datetime import datetime, timedelta
import sys
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator
sys.path.append("/opt/airflow/jobs")
from data_quality import run_checks
from load_postgres import load
DEFAULT_ARGS={"owner":"kush-govani","depends_on_past":False,"retries":2,"retry_delay":timedelta(minutes=2)}
with DAG(dag_id="ecommerce_batch_etl", description="PySpark transformation, PostgreSQL warehouse load, and quality validation", default_args=DEFAULT_ARGS, start_date=datetime(2026,1,1), schedule="@daily", catchup=False, max_active_runs=1, tags=["portfolio","pyspark","postgresql","data-engineering"]) as dag:
    validate_input=BashOperator(task_id="validate_input_file", bash_command="test -s /opt/airflow/data/raw/amazon_ecommerce_sample.csv")
    spark_transform=BashOperator(task_id="spark_transform", bash_command="spark-submit /opt/airflow/jobs/transform_ecommerce.py --input /opt/airflow/data/raw/amazon_ecommerce_sample.csv --output /opt/airflow/data/curated", env={"JAVA_HOME":"/usr/lib/jvm/java-17-openjdk-amd64"})
    warehouse_load=PythonOperator(task_id="load_postgresql_warehouse", python_callable=load)
    quality_checks=PythonOperator(task_id="run_data_quality_checks", python_callable=run_checks)
    validate_input >> spark_transform >> warehouse_load >> quality_checks
