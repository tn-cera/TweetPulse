from airflow.sdk import DAG
from airflow.providers.standard.operators.bash import BashOperator

import pendulum
from datetime import timedelta


default_args = {
    "owner": "tnmy",
    "retries": 2,
    "retry_delay": timedelta(minutes=1)
}


with DAG(
    dag_id="tweetpulse_batch_etl",
    description="TweetPulse batch ETL pipeline",
    start_date=pendulum.datetime(
        2026, 12, 26,
        tz="Asia/Kolkata"
    ),
    schedule=None,
    max_active_runs=1,
    tags=["tweetpulse", "etl"],
    default_args=default_args,
    catchup=False

) as dag:

    run_etl = BashOperator(
        task_id="run_script",
        bash_command=(
            "/home/tnmy/TweetPulse/.venv/bin/python main.py"
        ),
        cwd="/home/tnmy/TweetPulse"
    )