from airflow import DAG
from airflow.operators.bash import BashOperator
from datetime import datetime

with DAG(
    dag_id="run_database_migrations",
    description="Execute database schema migrations",
    start_date=datetime(2025,1,1),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    tags=["database", "migrations"]
) as dag:

    run_migrations = BashOperator(
        task_id="run_migrations",
        bash_command="python /opt/airflow/scripts/run_migrations.py"
    )