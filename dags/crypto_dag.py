from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator

from crypto_etl.producer import fetch_and_publish


def _run(logical_date, **_):
    # The logical date is stable across retries, which keeps event ids deterministic.
    fetch_and_publish(logical_date)


default_args = {
    "owner": "data_engineer",
    "retries": 2,
    "retry_delay": timedelta(seconds=30),
    "execution_timeout": timedelta(minutes=2),
}

with DAG(
    "crypto_kafka_pipeline",
    default_args=default_args,
    start_date=datetime(2023, 1, 1),
    schedule="* * * * *",
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    tags=["crypto", "kafka"],
) as dag:
    PythonOperator(
        task_id="fetch_api_and_produce_to_kafka",
        python_callable=_run,
    )
