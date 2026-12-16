"""Daily health checks for the local e-commerce data platform."""
from __future__ import annotations

import os
from datetime import datetime, timedelta
import requests
import mysql.connector
from airflow import DAG
from airflow.operators.python import PythonOperator


def check_mysql_source():
    conn = mysql.connector.connect(
        host=os.getenv("MYSQL_HOST", "mysql"), port=int(os.getenv("MYSQL_PORT", "3306")),
        user=os.environ["MYSQL_APP_USER"], password=os.environ["MYSQL_APP_PASSWORD"],
        database=os.getenv("MYSQL_DATABASE", "ecommerce"), connection_timeout=10,
    )
    try:
        cursor = conn.cursor()
        cursor.execute("SELECT COUNT(*) FROM orders")
        orders = cursor.fetchone()[0]
        cursor.execute("SELECT COUNT(*) FROM geolocation")
        geolocation = cursor.fetchone()[0]
        if orders <= 0 or geolocation <= 0:
            raise ValueError("Expected baseline tables are empty")
        print({"orders": orders, "geolocation": geolocation})
    finally:
        conn.close()


def check_debezium_connector():
    name = os.getenv("DEBEZIUM_CONNECTOR_NAME", "ecommerce-mysql-connector")
    base = os.getenv("DEBEZIUM_CONNECT_URL", "http://debezium-connect:8083")
    response = requests.get(f"{base}/connectors/{name}/status", timeout=15)
    response.raise_for_status()
    payload = response.json()
    connector_state = payload.get("connector", {}).get("state")
    task_states = [task.get("state") for task in payload.get("tasks", [])]
    if connector_state != "RUNNING" or any(state != "RUNNING" for state in task_states):
        raise RuntimeError(f"Debezium connector/task is not RUNNING: {payload}")
    print(payload)


def check_gold_delta_outputs():
    gold_root = "/opt/project/storage/gold"

    required = [
        "order_facts",
        "monthly_sales",
        "category_sales",
        "seller_performance",
        "payment_method_summary",
    ]

    missing = [
        table for table in required
        if not os.path.isdir(os.path.join(gold_root, table, "_delta_log"))
    ]

    if missing:
        raise FileNotFoundError(f"Gold Delta outputs missing: {missing}")

    print(f"All {len(required)} Gold Delta tables verified: {required}")

with DAG(
    dag_id="ecommerce_platform_health",
    description="Check MySQL baseline, Debezium connector and Delta Gold outputs",
    start_date=datetime(2026, 1, 1),
    schedule="@daily",
    catchup=False,
    default_args={"owner": "data-engineering", "retries": 1, "retry_delay": timedelta(minutes=2)},
    tags=["ecommerce", "data-engineering", "quality"],
) as dag:
    mysql_check = PythonOperator(task_id="check_mysql_source", python_callable=check_mysql_source)
    connector_check = PythonOperator(task_id="check_debezium_connector", python_callable=check_debezium_connector)
    gold_check = PythonOperator(task_id="check_gold_delta_outputs", python_callable=check_gold_delta_outputs)
    mysql_check >> connector_check >> gold_check
