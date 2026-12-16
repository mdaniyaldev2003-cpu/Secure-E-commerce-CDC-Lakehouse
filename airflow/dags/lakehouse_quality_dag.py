import os
from pathlib import Path
from datetime import datetime, timedelta, timezone

import mysql.connector
import requests

from airflow import DAG
from airflow.operators.python import PythonOperator


TABLES = [
    "customers", "sellers", "products",
    "product_category_translation", "orders",
    "order_items", "payments", "reviews", "geolocation"
]


def verify_mysql_source():
    connection = mysql.connector.connect(
        host=os.getenv("MYSQL_HOST", "mysql"),
        port=int(os.getenv("MYSQL_PORT", "3306")),
        database=os.getenv("MYSQL_DATABASE", "ecommerce"),
        user=os.environ["MYSQL_APP_USER"],
        password=os.environ["MYSQL_APP_PASSWORD"],
        connection_timeout=15
    )

    try:
        cursor = connection.cursor()
        cursor.execute("SHOW TABLES")
        available = {row[0] for row in cursor.fetchall()}

        missing = set(TABLES) - available
        if missing:
            raise RuntimeError(f"Missing MySQL tables: {sorted(missing)}")

        for table in TABLES:
            cursor.execute(f"SELECT COUNT(*) FROM `{table}`")
            count = cursor.fetchone()[0]
            if count <= 0:
                raise RuntimeError(f"MySQL table is empty: {table}")
            print(f"MySQL {table}: {count:,} rows")

        cursor.close()
    finally:
        connection.close()


def verify_debezium_connector():
    base_url = os.getenv(
        "DEBEZIUM_CONNECT_URL",
        "http://debezium-connect:8083"
    ).rstrip("/")

    connector = os.getenv(
        "DEBEZIUM_CONNECTOR_NAME",
        "ecommerce-mysql-connector"
    )

    response = requests.get(
        f"{base_url}/connectors/{connector}/status",
        timeout=20
    )
    response.raise_for_status()

    status = response.json()
    connector_state = status.get("connector", {}).get("state")
    task_states = [
        task.get("state")
        for task in status.get("tasks", [])
    ]

    print(f"Connector: {connector_state}")
    print(f"Tasks: {task_states}")

    if connector_state != "RUNNING":
        raise RuntimeError("Debezium connector is not RUNNING")

    if not task_states or any(state != "RUNNING" for state in task_states):
        raise RuntimeError("Debezium connector tasks are not all RUNNING")


def verify_delta_layers():
    root = Path("/opt/project/storage")

    historical_tables = [
        "customers", "sellers", "products",
        "product_category_translation", "orders",
        "order_items", "payments", "reviews", "geolocation"
    ]

    locations = []

    for table in historical_tables:
        locations.append(root / "bronze" / "historical" / table)
        locations.append(root / "silver" / "historical" / table)

    locations.extend([
        root / "bronze" / "cdc_events_v2",
        root / "silver" / "cdc_events"
    ])

    gold_tables = [
        "order_facts",
        "monthly_sales",
        "category_sales",
        "seller_performance",
        "payment_method_summary"
    ]

    for table in gold_tables:
        locations.append(root / "gold" / table)

    for path in locations:
        log_path = path / "_delta_log"
        json_logs = list(log_path.glob("*.json")) if log_path.exists() else []

        if not json_logs:
            raise RuntimeError(f"Missing Delta transaction log: {path}")

    print(f"Verified {len(locations)} Delta table locations.")


with DAG(
    dag_id="lakehouse_quality_dag",
    description="Verify MySQL, Debezium CDC and local Delta Lake layers",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "data-engineering",
        "retries": 1,
        "retry_delay": timedelta(minutes=2)
    },
    tags=["lakehouse", "quality", "cdc"]
) as dag:

    mysql_check = PythonOperator(
        task_id="verify_mysql_source",
        python_callable=verify_mysql_source
    )

    debezium_check = PythonOperator(
        task_id="verify_debezium_connector",
        python_callable=verify_debezium_connector
    )

    delta_check = PythonOperator(
        task_id="verify_delta_layers",
        python_callable=verify_delta_layers
    )

    mysql_check >> debezium_check >> delta_check