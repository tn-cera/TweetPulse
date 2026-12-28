from airflow.sdk import DAG, Variable

from airflow.providers.standard.operators.bash import BashOperator
from airflow.providers.standard.operators.python import PythonOperator
from airflow.providers.standard.sensors.filesystem import FileSensor

from airflow.providers.common.sql.operators.sql import (
    SQLExecuteQueryOperator
)

from airflow.providers.postgres.hooks.postgres import PostgresHook

import pendulum
from datetime import timedelta
from pathlib import Path


# 1. Project configuration

PROJECT_DIR = "{{ var.value.tweetpulse_project_dir }}"

SOURCE_FILE = f"{PROJECT_DIR}/data/raw/tweetpulse_raw.csv"

POSTGRES_CONN_ID = "tweetpulse_postgres"


# 2. Default task configuration

default_args = {
    "owner": "tnmy",
    "retries": 2,
    "retry_delay": timedelta(minutes=1)
}


# 3. Environment validation

def validate_environment():

    project_dir = Variable.get(
        "tweetpulse_project_dir"
    )

    project = Path(project_dir)

    python_path = project / ".venv/bin/python"
    script_path = project / "main.py"

    if not python_path.is_file():
        raise FileNotFoundError(
            "Python interpreter not found"
        )

    if not script_path.is_file():
        raise FileNotFoundError(
            "ETL script not found"
        )

    print("Project directory:", project_dir)
    print("Environment validation successful")


# 4. XCom producer

def inspect_source(file_path, **context):

    file = Path(file_path)

    metadata = {
        "file_name": file.name,
        "file_path": str(file.resolve()),
        "file_size": file.stat().st_size
    }

    ti = context["ti"]

    ti.xcom_push(
        key="source_metadata",
        value=metadata
    )

    print("Source metadata pushed successfully")


# 5. XCom consumer

def report_source(**context):

    ti = context["ti"]

    metadata = ti.xcom_pull(
        task_ids="inspect_source",
        key="source_metadata"
    )

    if metadata is None:
        raise ValueError("Source metadata not found")

    print("File name:", metadata["file_name"])
    print("File path:", metadata["file_path"])
    print("File size:", metadata["file_size"])


# 6. Database quality validation

def validate_database():

    hook = PostgresHook(
        postgres_conn_id=POSTGRES_CONN_ID
    )

    # Check total records

    total_records = hook.get_first(
        """
        SELECT COUNT(*)
        FROM analytics.tweets;
        """
    )[0]

    # Check duplicate tweet IDs

    duplicate_records = hook.get_first(
        """
        SELECT COUNT(*) - COUNT(DISTINCT tweet_id)
        FROM analytics.tweets;
        """
    )[0]

    # Check missing essential values

    missing_records = hook.get_first(
        """
        SELECT COUNT(*)
        FROM analytics.tweets
        WHERE tweet_id IS NULL
           OR created_at IS NULL;
        """
    )[0]

    # Check negative metrics

    invalid_records = hook.get_first(
        """
        SELECT COUNT(*)
        FROM analytics.tweets
        WHERE likes < 0
           OR retweets < 0
           OR replies < 0
           OR followers_count < 0
           OR total_engagement < 0;
        """
    )[0]

    # Display validation results

    print("Total records:", total_records)
    print("Duplicate records:", duplicate_records)
    print("Missing essential values:", missing_records)
    print("Invalid records:", invalid_records)

    # Apply quality rules

    if total_records == 0:
        raise ValueError("Database table is empty")

    if duplicate_records > 0:
        raise ValueError("Duplicate records detected")

    if missing_records > 0:
        raise ValueError("Missing essential values detected")

    if invalid_records > 0:
        raise ValueError("Invalid numeric values detected")

    print("Database quality validation successful")


# 7. DAG configuration

with DAG(
    dag_id="tweetpulse_batch_etl",
    description="TweetPulse batch ETL pipeline",
    default_args=default_args,

    start_date=pendulum.datetime(
        2026, 12, 26,
        tz="Asia/Kolkata"
    ),

    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["tweetpulse", "etl"]

) as dag:

    # Task 1: Source availability

    wait_for_source = FileSensor(
        task_id="wait_for_source",
        filepath=SOURCE_FILE,
        fs_conn_id="fs_default",
        poke_interval=15,
        timeout=120,
        mode="reschedule",
        retries=0
    )

    # Task 2: Environment validation

    validate_env = PythonOperator(
        task_id="validate_environment",
        python_callable=validate_environment
    )

    # Task 3: XCom producer

    inspect_task = PythonOperator(
        task_id="inspect_source",
        python_callable=inspect_source,
        op_kwargs={
            "file_path": SOURCE_FILE
        }
    )

    # Task 4: XCom consumer

    report_task = PythonOperator(
        task_id="report_source",
        python_callable=report_source
    )

    # Task 5: PostgreSQL connectivity

    check_postgres = SQLExecuteQueryOperator(
        task_id="check_postgres",
        conn_id=POSTGRES_CONN_ID,
        sql="SELECT 1;",
        do_xcom_push=False
    )

    # Task 6: Execute ETL

    run_etl = BashOperator(
        task_id="run_script",
        bash_command=(
            f'"{PROJECT_DIR}/.venv/bin/python" main.py'
        ),
        cwd=PROJECT_DIR,
        do_xcom_push=False
    )

    # Task 7: Database quality validation

    validate_db = PythonOperator(
        task_id="validate_database",
        python_callable=validate_database,
        do_xcom_push=False
    )

    # 8. Dependencies

    (
        wait_for_source
        >> validate_env
        >> inspect_task
        >> report_task
        >> check_postgres
        >> run_etl
        >> validate_db
    )