import sys
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.python import PythonOperator

sys.path.append("/opt/airflow")
from include.etl import extract_and_load_raw, transform_to_gold

default_args = {
    "owner": "lucas",
    "retries": 1,
    "retry_delay": timedelta(minutes=2),
}

with DAG(
    dag_id="weather_data_quality_pipeline",
    default_args=default_args,
    description="Pipeline ETL com circuit breaker de Data Quality (Soda Core)",
    schedule="*/30 * * * *",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["lab", "data-quality", "soda"],
) as dag:

    t_extract = PythonOperator(
        task_id="extract_and_load_raw",
        python_callable=extract_and_load_raw,
    )

    t_dq_raw = BashOperator(
        task_id="dq_check_raw",
        bash_command="soda scan -d analytics_dw -c /opt/airflow/soda/configuration.yml /opt/airflow/soda/checks_raw.yml",
    )

    t_transform = PythonOperator(
        task_id="transform_to_gold",
        python_callable=transform_to_gold,
    )

    t_dq_gold = BashOperator(
        task_id="dq_check_gold",
        bash_command="soda scan -d analytics_dw -c /opt/airflow/soda/configuration.yml /opt/airflow/soda/checks_gold.yml",
    )

    t_extract >> t_dq_raw >> t_transform >> t_dq_gold