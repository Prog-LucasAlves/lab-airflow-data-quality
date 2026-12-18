import sys
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

sys.path.append("/opt/airflow")
from include.dimensions import load_dim_cities_ibge, load_dim_climate_baseline

default_args = {
    "owner": "lucas",
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="weather_dimensions_refresh",
    default_args=default_args,
    description="Atualização mensal das dimensões IBGE (população) e baseline histórico climático (5 anos)",
    schedule="@monthly",
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["lab", "dimensions", "ibge", "climate-baseline"],
) as dag:

    t_ibge = PythonOperator(
        task_id="refresh_dim_cities_ibge",
        python_callable=load_dim_cities_ibge,
    )

    t_baseline = PythonOperator(
        task_id="refresh_dim_climate_baseline",
        python_callable=load_dim_climate_baseline,
    )

    t_ibge >> t_baseline
