
import argparse
import csv
import hashlib
import json
import os
import sys
import time
from pathlib import Path

import mysql.connector

PROJECT_ROOT = Path(__file__).resolve().parents[2]
CSV_PATH = PROJECT_ROOT / "data" / "olist" / "olist_geolocation_dataset.csv"
COLUMNS = [
    "geolocation_zip_code_prefix",
    "geolocation_lat",
    "geolocation_lng",
    "geolocation_city",
    "geolocation_state",
]


def load_env():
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
    load_env()
    user = os.getenv("MYSQL_APP_USER")
    password = os.getenv("MYSQL_APP_PASSWORD")
    if not user or not password:
        raise ValueError("MYSQL_APP_USER or MYSQL_APP_PASSWORD is missing in .env")
    return mysql.connector.connect(
        host="127.0.0.1",
        port=int(os.getenv("MYSQL_HOST_PORT", "3308")),
        user=user,
        password=password,
        database=os.getenv("MYSQL_DATABASE", "ecommerce"),
        charset="utf8mb4",
        connection_timeout=15,
    )


def clean_value(value):
    if value is None:
        return None
    value = value.strip()
    return value if value else None


def generate_row_hash(values):
    payload = json.dumps(values, ensure_ascii=False, separators=(",", ":"))
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()


def insert_batch(cursor, batch):
    sql = """
        INSERT INTO geolocation (
            geolocation_zip_code_prefix,
            geolocation_lat,
            geolocation_lng,
            geolocation_city,
            geolocation_state,
            row_hash
        )
        VALUES (%s, %s, %s, %s, %s, %s)
        ON DUPLICATE KEY UPDATE row_hash = geolocation.row_hash
    """
    cursor.executemany(sql, batch)
    return cursor.rowcount


def load_geolocation(batch_size, row_limit=None):
    if not CSV_PATH.exists():
        raise FileNotFoundError(f"Geolocation CSV not found: {CSV_PATH}")

    connection = None
    cursor = None
    total_read = 0
    total_inserted = 0
    total_duplicates = 0
    batch = []
    start_time = time.perf_counter()

    try:
        connection = get_connection()
        cursor = connection.cursor()
        print("MySQL connection successful!")
        print("Starting geolocation ingestion...")

        with CSV_PATH.open("r", encoding="utf-8-sig", newline="") as file:
            reader = csv.DictReader(file)
            if not reader.fieldnames:
                raise ValueError("CSV header missing.")
            missing = set(COLUMNS) - set(reader.fieldnames)
            if missing:
                raise ValueError(f"Missing columns: {sorted(missing)}")

            for row in reader:
                if None in row:
                    raise ValueError(f"Unexpected extra fields at line {reader.line_num}")
                values = tuple(clean_value(row.get(column)) for column in COLUMNS)
                row_hash = generate_row_hash(values)
                batch.append((*values, row_hash))
                total_read += 1

                if len(batch) >= batch_size:
                    inserted = insert_batch(cursor, batch)
                    connection.commit()
                    total_inserted += inserted
                    total_duplicates += len(batch) - inserted
                    batch.clear()
                    if total_read % 50000 < batch_size:
                        print(
                            f"Read: {total_read:,} | Inserted: {total_inserted:,} | "
                            f"Duplicates: {total_duplicates:,}"
                        )
                if row_limit and total_read >= row_limit:
                    break

            if batch:
                inserted = insert_batch(cursor, batch)
                connection.commit()
                total_inserted += inserted
                total_duplicates += len(batch) - inserted

        elapsed = time.perf_counter() - start_time
        print("\nGEOLOCATION INGESTION SUMMARY")
        print(f"Source records read: {total_read:,}")
        print(f"New records inserted: {total_inserted:,}")
        print(f"Exact duplicates skipped: {total_duplicates:,}")
        print(f"Processing time: {elapsed:.2f} seconds")
        print("Geolocation ingestion successful!")
    except Exception:
        if connection and connection.is_connected():
            connection.rollback()
        raise
    finally:
        if cursor:
            cursor.close()
        if connection and connection.is_connected():
            connection.close()
            print("MySQL connection closed.")


def main():
    parser = argparse.ArgumentParser(description="Load Olist geolocation rows with SHA-256 deduplication.")
    parser.add_argument("--batch-size", type=int, default=500)
    parser.add_argument("--limit", type=int, default=None, help="Optional source row limit for testing")
    args = parser.parse_args()
    if args.batch_size <= 0:
        parser.error("--batch-size must be positive")
    if args.limit is not None and args.limit <= 0:
        parser.error("--limit must be positive")
    try:
        load_geolocation(args.batch_size, args.limit)
        return 0
    except Exception as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
