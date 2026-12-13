from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator

with DAG(
    dag_id="cloud_finops_pipeline",
    start_date=datetime(2026, 1, 1),
    schedule="*/5 * * * *",
    catchup=False,
    default_args={
        "owner": "trainee",
        "retries": 2,
        "retry_delay": timedelta(minutes=1),
    },
    tags=["finops", "kafka", "mysql"],
) as dag:
    process_kafka_batch = BashOperator(
        task_id="validate_and_load_batch",
        bash_command="python /opt/airflow/app/consumer.py",
    )