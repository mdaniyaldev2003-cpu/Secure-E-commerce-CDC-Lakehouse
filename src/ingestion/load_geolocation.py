
import argparse
import csv
import hashlib
import json
import os
import sys
import time

from pathlib import Path

import mysql.connector


# --------------------------------------------------
# PATHS AND CONFIGURATION
# --------------------------------------------------

PROJECT_ROOT = Path(__file__).resolve().parents[2]

CSV_PATH = (
    PROJECT_ROOT
    / "data"
    / "olist"
    / "olist_geolocation_dataset.csv"
)

COLUMNS = [
    "geolocation_zip_code_prefix",
    "geolocation_lat",
    "geolocation_lng",
    "geolocation_city",
    "geolocation_state",
]

BATCH_SIZE = 500


# --------------------------------------------------
# LOAD ENVIRONMENT VARIABLES
# --------------------------------------------------

def load_env():

    env_path = PROJECT_ROOT / ".env"

    if not env_path.exists():
        raise FileNotFoundError(".env file not found")

    for line in env_path.read_text(encoding="utf-8").splitlines():

        line = line.strip()

        if not line or line.startswith("#") or "=" not in line:
            continue

        key, value = line.split("=", 1)

        os.environ.setdefault(key.strip(), value.strip())


# --------------------------------------------------
# MYSQL CONNECTION
# --------------------------------------------------

def get_connection():

    load_env()

    return mysql.connector.connect(
        host="127.0.0.1",
        port=int(os.getenv("MYSQL_HOST_PORT", "3308")),
        user=os.getenv("MYSQL_APP_USER"),
        password=os.getenv("MYSQL_APP_PASSWORD"),
        database=os.getenv("MYSQL_DATABASE", "ecommerce"),
        charset="utf8mb4",
        connection_timeout=15,
    )


# --------------------------------------------------
# DATA NORMALIZATION
# --------------------------------------------------

def clean_value(value):

    if value is None:
        return None

    value = value.strip()

    return value if value else None


# --------------------------------------------------
# HASH GENERATION
# --------------------------------------------------

def generate_row_hash(values):

    payload = json.dumps(
        values,
        ensure_ascii=False,
        separators=(",", ":"),
    )

    return hashlib.sha256(
        payload.encode("utf-8")
    ).hexdigest()


# --------------------------------------------------
# BATCH INSERTION WITH DEDUPLICATION
# --------------------------------------------------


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

        ON DUPLICATE KEY UPDATE
            row_hash = geolocation.row_hash
    """

    cursor.executemany(sql, batch)

    return cursor.rowcount



# --------------------------------------------------
# MAIN LOADER
# --------------------------------------------------

def load_geolocation(batch_size, row_limit=None):

    if not CSV_PATH.exists():
        raise FileNotFoundError(
            f"Geolocation CSV not found: {CSV_PATH}"
        )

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

        with CSV_PATH.open(
            "r",
            encoding="utf-8-sig",
            newline="",
        ) as file:

            reader = csv.DictReader(file)

            if not reader.fieldnames:
                raise ValueError("CSV header missing.")

            missing_columns = set(COLUMNS) - set(reader.fieldnames)

            if missing_columns:
                raise ValueError(
                    f"Missing columns: {missing_columns}"
                )

            for row in reader:

                if None in row:
                    raise ValueError(
                        f"Unexpected extra fields at line {reader.line_num}"
                    )

                values = tuple(
                    clean_value(row.get(column))
                    for column in COLUMNS
                )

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
                            f"Read: {total_read:,} | "
                            f"Inserted: {total_inserted:,} | "
                            f"Duplicates: {total_duplicates:,}"
                        )

                if row_limit and total_read >= row_limit:
                    break

            # Process remaining records
            if batch:

                inserted = insert_batch(cursor, batch)

                connection.commit()

                total_inserted += inserted
                total_duplicates += len(batch) - inserted

                batch.clear()

        elapsed = time.perf_counter() - start_time

        print("\n" + "=" * 50)
        print("GEOLOCATION INGESTION SUMMARY")
        print("=" * 50)

        print(f"Source records read: {total_read:,}")
        print(f"New records inserted: {total_inserted:,}")
        print(f"Exact duplicates skipped: {total_duplicates:,}")
        print(f"Processing time: {elapsed:.2f} seconds")

        print("\nGeolocation ingestion successful!")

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


# --------------------------------------------------
# ENTRY POINT
# --------------------------------------------------

def main():

    parser = argparse.ArgumentParser(
        description="Olist geolocation batch loader"
    )

    parser.add_argument(
        "--batch-size",
        type=int,
        default=BATCH_SIZE,
    )

    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Optional number of CSV rows to test",
    )

    args = parser.parse_args()

    if args.batch_size <= 0:
        parser.error("Batch size must be positive.")

    if args.limit is not None and args.limit <= 0:
        parser.error("Limit must be positive.")

    try:

        load_geolocation(
            batch_size=args.batch_size,
            row_limit=args.limit,
        )

    except Exception as error:

        print(f"ERROR: {error}", file=sys.stderr)

        return 1

    return 0


if __name__ == "__main__":
    sys.exit(main())
