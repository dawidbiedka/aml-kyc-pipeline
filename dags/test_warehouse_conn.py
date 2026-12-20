from datetime import datetime

from airflow.providers.common.sql.operators.sql import SQLExecuteQueryOperator
from airflow.sdk import dag


@dag(
    dag_id="test_warehouse_conn",
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["test"],
)
def test_warehouse_conn():
    SQLExecuteQueryOperator(
        task_id="check_warehouse",
        conn_id="warehouse_db",
        sql="SELECT version();",
    )


test_warehouse_conn()