FROM apache/airflow:2.10.4-python3.12

USER airflow

RUN pip install --no-cache-dir \
    soda-core-postgres \
    pandas \
    requests \
    psycopg2-binary