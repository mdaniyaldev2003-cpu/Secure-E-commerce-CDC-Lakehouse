
import argparse
import csv
import os
import sys
import time
from pathlib import Path

import mysql.connector

PROJECT_ROOT = Path(__file__).resolve().parents[2]
DATA_DIR = PROJECT_ROOT / "data" / "olist"

TABLES = {
    "customers": {
        "file": "olist_customers_dataset.csv",
        "columns": ["customer_id", "customer_unique_id", "customer_zip_code_prefix", "customer_city", "customer_state"],
    },
    "sellers": {
        "file": "olist_sellers_dataset.csv",
        "columns": ["seller_id", "seller_zip_code_prefix", "seller_city", "seller_state"],
    },
    "products": {
        "file": "olist_products_dataset.csv",
        "columns": ["product_id", "product_category_name", "product_name_lenght", "product_description_lenght", "product_photos_qty", "product_weight_g", "product_length_cm", "product_height_cm", "product_width_cm"],
    },
    "product_category_translation": {
        "file": "product_category_name_translation.csv",
        "columns": ["product_category_name", "product_category_name_english"],
    },
    "orders": {
        "file": "olist_orders_dataset.csv",
        "columns": ["order_id", "customer_id", "order_status", "order_purchase_timestamp", "order_approved_at", "order_delivered_carrier_date", "order_delivered_customer_date", "order_estimated_delivery_date"],
    },
    "order_items": {
        "file": "olist_order_items_dataset.csv",
        "columns": ["order_id", "order_item_id", "product_id", "seller_id", "shipping_limit_date", "price", "freight_value"],
    },
    "payments": {
        "file": "olist_order_payments_dataset.csv",
        "columns": ["order_id", "payment_sequential", "payment_type", "payment_installments", "payment_value"],
    },
    "reviews": {
        "file": "olist_order_reviews_dataset.csv",
        "columns": ["review_id", "order_id", "review_score", "review_comment_title", "review_comment_message", "review_creation_date", "review_answer_timestamp"],
    },
}


def load_env_file():
    env_path = PROJECT_ROOT / ".env"
    if not env_path.exists():
        raise FileNotFoundError(".env not found. Copy .env.example to .env and set credentials.")
    for line in env_path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip())


def get_connection():
    load_env_file()
    config = {
        "host": "127.0.0.1",
        "port": int(os.getenv("MYSQL_HOST_PORT", "3308")),
        "user": os.getenv("MYSQL_APP_USER"),
        "password": os.getenv("MYSQL_APP_PASSWORD"),
        "database": os.getenv("MYSQL_DATABASE", "ecommerce"),
        "charset": "utf8mb4",
        "connection_timeout": 15,
    }
    if not config["user"] or not config["password"]:
        raise ValueError("MYSQL_APP_USER or MYSQL_APP_PASSWORD is missing in .env")
    return mysql.connector.connect(**config)


def clean_value(value):
    if value is None:
        return None
    value = value.strip()
    return value if value else None


def insert_batch(cursor, table_name, columns, batch):
    quoted_columns = ", ".join(f"`{column}`" for column in columns)
    single_row = "(" + ", ".join(["%s"] * len(columns)) + ")"
    all_rows = ", ".join([single_row] * len(batch))
    update_columns = ", ".join(f"`{column}` = incoming.`{column}`" for column in columns)
    sql = f"""
        INSERT INTO `{table_name}` ({quoted_columns})
        VALUES {all_rows} AS incoming
        ON DUPLICATE KEY UPDATE {update_columns}
    """
    values = tuple(value for row in batch for value in row)
    cursor.execute(sql, values)


def load_table(connection, table_name, batch_size):
    config = TABLES[table_name]
    csv_path = DATA_DIR / config["file"]
    columns = config["columns"]
    if not csv_path.exists():
        raise FileNotFoundError(f"CSV not found: {csv_path}")

    print(f"\nStarting table: {table_name}")
    processed = 0
    start_time = time.perf_counter()
    cursor = connection.cursor()
    try:
        with csv_path.open("r", encoding="utf-8-sig", newline="") as file:
            reader = csv.DictReader(file)
            if not reader.fieldnames:
                raise ValueError("CSV header is missing.")
            missing = set(columns) - set(reader.fieldnames)
            if missing:
                raise ValueError(f"Missing CSV columns: {sorted(missing)}")
            batch = []
            for row in reader:
                if None in row:
                    raise ValueError(f"Unexpected extra CSV fields near line {reader.line_num}")
                batch.append(tuple(clean_value(row.get(column)) for column in columns))
                if len(batch) >= batch_size:
                    insert_batch(cursor, table_name, columns, batch)
                    connection.commit()
                    processed += len(batch)
                    batch.clear()
                    if processed % 10000 < batch_size:
                        print(f"Processed {processed:,} rows...")
            if batch:
                insert_batch(cursor, table_name, columns, batch)
                connection.commit()
                processed += len(batch)
    except Exception:
        connection.rollback()
        raise
    finally:
        cursor.close()

    elapsed = time.perf_counter() - start_time
    print(f"Completed: {table_name} | Rows processed: {processed:,} | Time: {elapsed:.2f}s")
    return processed


def main():
    parser = argparse.ArgumentParser(description="Load Olist CSV files into MySQL in batches.")
    parser.add_argument("--tables", nargs="+", choices=list(TABLES), default=list(TABLES))
    parser.add_argument("--batch-size", type=int, default=500)
    args = parser.parse_args()
    if args.batch_size <= 0:
        parser.error("--batch-size must be positive")

    connection = None
    try:
        print("OLIST MYSQL BATCH LOADER")
        connection = get_connection()
        print("MySQL connection successful!")
        total_rows = 0
        for table_name in args.tables:
            total_rows += load_table(connection, table_name, args.batch_size)
        print(f"\nTotal rows processed: {total_rows:,}")
        print("All requested tables processed successfully.")
        return 0
    except Exception as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1
    finally:
        if connection and connection.is_connected():
            connection.close()
            print("MySQL connection closed.")


if __name__ == "__main__":
    sys.exit(main())
