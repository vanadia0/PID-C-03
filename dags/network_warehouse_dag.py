import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.bash import BashOperator


default_args = {
    "owner": "pid-c-03",
    "retries": 2,
    "retry_delay": timedelta(minutes=1),
}

with DAG(
    dag_id="network_warehouse_etl",
    default_args=default_args,
    description="ETL 7 hari + streaming Jaringan Kampus (MySQL master + MongoDB raw -> PostgreSQL Star Schema)",
    start_date=datetime(2026, 1, 1),
    schedule_interval="0 * * * *",
    catchup=False,
    max_active_runs=1,
    tags=["pid", "network", "warehouse"],
) as dag:
    run_etl = BashOperator(
        task_id="extract_clean_load",
        bash_command="python /opt/airflow/etl/etl_network.py",
        env={
            "POSTGRES_DSN": os.getenv(
                "POSTGRES_DSN",
                "postgresql://pid:pidpassword@postgres:5432/network_warehouse",
            ),
            "MONGODB_URI": os.getenv(
                "MONGODB_URI",
                "mongodb://pid:pidpassword@mongodb:27017/network_telemetry?authSource=admin",
            ),
            "MONGO_DATABASE": os.getenv("MONGO_DATABASE", "network_telemetry"),
            "MYSQL_HOST": os.getenv("MYSQL_HOST", "mysql"),
            "MYSQL_PORT": os.getenv("MYSQL_PORT", "3306"),
            "MYSQL_DATABASE": os.getenv("MYSQL_DATABASE", "network_master"),
            "MYSQL_USER": os.getenv("MYSQL_USER", "pid"),
            "MYSQL_PASSWORD": os.getenv("MYSQL_PASSWORD", "pidpassword"),
        },
        append_env=True,
    )
