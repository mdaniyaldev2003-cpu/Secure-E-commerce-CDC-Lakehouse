from datetime import datetime, timedelta
import os
import requests
import mysql.connector

from airflow import DAG
from airflow.operators.python import PythonOperator


def check_mysql():
    conn = mysql.connector.connect(
        host=os.getenv("MYSQL_HOST", "mysql"),
        port=int(os.getenv("MYSQL_PORT", "3306")),
        user=os.environ["MYSQL_APP_USER"],
        password=os.environ["MYSQL_APP_PASSWORD"],
        database=os.getenv("MYSQL_DATABASE", "ecommerce"),
        connection_timeout=10,
    )
    try:
        cursor = conn.cursor()
        cursor.execute("SELECT COUNT(*) FROM orders")
        orders = cursor.fetchone()[0]

        cursor.execute("""
            SELECT COUNT(*)
            FROM information_schema.tables
            WHERE table_schema = 'ecommerce'
            AND table_name = 'cdc_pipeline_test_20261216'
        """)
        test_table = cursor.fetchone()[0]

        if orders <= 0 or test_table != 1:
            raise RuntimeError("MySQL source or CDC test table check failed.")

        print(f"MySQL healthy. Orders: {orders}; CDC test table exists.")
    finally:
        conn.close()


def check_debezium():
    base = os.getenv(
        "DEBEZIUM_CONNECT_URL",
        "http://debezium-connect:8083"
    )
    name = os.getenv(
        "DEBEZIUM_CONNECTOR_NAME",
        "ecommerce-mysql-connector"
    )

    response = requests.get(
        f"{base}/connectors/{name}/status",
        timeout=15
    )
    response.raise_for_status()
    data = response.json()

    if data.get("connector", {}).get("state") != "RUNNING":
        raise RuntimeError("Debezium connector is not RUNNING.")

    if not data.get("tasks") or any(
        task.get("state") != "RUNNING"
        for task in data["tasks"]
    ):
        raise RuntimeError("A Debezium task is not RUNNING.")

    print("Debezium connector and tasks are RUNNING.")


def check_spark_stream():
    path = "/opt/project/storage/logs/live_kafka_to_s3_final.log"

    if not os.path.isfile(path):
        raise FileNotFoundError(f"Spark log not found: {path}")

    with open(path, encoding="utf-8", errors="replace") as f:
        content = f.read()

    required = [
        "Kafka -> S3 Bronze stream started.",
        "S3 Bronze -> PII-protected Silver stream started.",
    ]

    missing = [marker for marker in required if marker not in content]

    errors = [
        "[STREAM_FAILED]",
        "ModuleNotFoundError",
        "Traceback (most recent call last)",
    ]

    found_errors = [error for error in errors if error in content]

    if missing or found_errors:
        raise RuntimeError(
            f"Spark stream verification failed. "
            f"Missing: {missing}; errors: {found_errors}"
        )

    print("Both Spark streaming queries reported successful startup.")


def check_gold():
    root = "/opt/project/storage/gold"

    tables = [
        "order_facts",
        "monthly_sales",
        "category_sales",
        "seller_performance",
        "payment_method_summary",
    ]

    missing = [
        table for table in tables
        if not os.path.isdir(os.path.join(root, table, "_delta_log"))
    ]

    if missing:
        raise RuntimeError(f"Gold tables missing: {missing}")

    print("All five historical Gold Delta tables verified.")


with DAG(
    dag_id="live_cdc_pipeline_monitor",
    description="Monitor MySQL, Debezium, Spark CDC streams and Gold tables",
    start_date=datetime(2026, 1, 1),
    schedule=None,
    catchup=False,
    default_args={
        "owner": "data-engineering",
        "retries": 1,
        "retry_delay": timedelta(minutes=2),
    },
    tags=["ecommerce", "cdc", "lakehouse", "monitoring"],
) as dag:

    mysql_check = PythonOperator(
        task_id="check_mysql_source",
        python_callable=check_mysql,
    )

    debezium_check = PythonOperator(
        task_id="check_debezium_connector",
        python_callable=check_debezium,
    )

    spark_check = PythonOperator(
        task_id="check_spark_stream",
        python_callable=check_spark_stream,
    )

    gold_check = PythonOperator(
        task_id="check_gold_delta_tables",
        python_callable=check_gold,
    )

    mysql_check >> debezium_check >> spark_check >> gold_check