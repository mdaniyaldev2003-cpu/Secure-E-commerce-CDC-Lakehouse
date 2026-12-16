from pathlib import Path
from datetime import datetime, timedelta, timezone

from airflow import DAG
from airflow.operators.python import PythonOperator


TABLES = [
    "customers", "sellers", "products",
    "product_category_translation", "orders",
    "order_items", "payments", "reviews", "geolocation"
]


def verify_historical_delta():
    root = Path("/opt/project/storage")

    for table in TABLES:
        for layer in ["bronze", "silver"]:
            path = root / layer / "historical" / table / "_delta_log"

            if not list(path.glob("*.json")):
                raise RuntimeError(
                    f"Historical {layer} Delta table missing: {table}"
                )

        print(f"Historical Bronze and Silver verified: {table}")

    print(f"All {len(TABLES)} historical tables verified.")


def verify_gold_delta():
    root = Path("/opt/project/storage/gold")

    tables = [
        "order_facts",
        "monthly_sales",
        "category_sales",
        "seller_performance",
        "payment_method_summary"
    ]

    for table in tables:
        path = root / table / "_delta_log"

        if not list(path.glob("*.json")):
            raise RuntimeError(f"Gold Delta table missing: {table}")

        print(f"Gold table verified: {table}")


with DAG(
    dag_id="olist_initial_load_dag",
    description="Validate previously completed Olist historical Bronze, Silver and Gold data. Does not reload data.",
    start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),
    schedule=None,
    catchup=False,
    max_active_runs=1,
    default_args={
        "owner": "data-engineering",
        "retries": 1,
        "retry_delay": timedelta(minutes=2)
    },
    tags=["olist", "historical", "validation"]
) as dag:

    bronze_silver_check = PythonOperator(
        task_id="verify_historical_bronze_and_silver",
        python_callable=verify_historical_delta
    )

    gold_check = PythonOperator(
        task_id="verify_gold_analytics",
        python_callable=verify_gold_delta
    )

    bronze_silver_check >> gold_check