"""Create synthetic INSERT/UPDATE/DELETE records for CDC demonstrations."""
from __future__ import annotations

import argparse
import os
import sys
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import mysql.connector

ROOT = Path(__file__).resolve().parents[2]


def load_env() -> None:
    env_path = ROOT / ".env"
    if not env_path.exists():
        raise FileNotFoundError(".env is missing. Copy .env.example and set credentials.")
    for line in env_path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        os.environ.setdefault(key.strip(), value.strip())


def connect():
    load_env()
    return mysql.connector.connect(
        host="127.0.0.1",
        port=int(os.getenv("MYSQL_HOST_PORT", "3308")),
        user=os.getenv("MYSQL_APP_USER"),
        password=os.getenv("MYSQL_APP_PASSWORD"),
        database=os.getenv("MYSQL_DATABASE", "ecommerce"),
        connection_timeout=15,
    )


def now_utc_naive():
    return datetime.now(timezone.utc).replace(tzinfo=None)


def run_demo():
    event_id = str(uuid.uuid4())
    customer_ref = uuid.uuid4().hex
    connection = connect()
    cursor = connection.cursor()
    try:
        now = now_utc_naive()
        cursor.execute(
            """INSERT INTO cdc_demo_events
               (event_id, customer_ref, full_name, email, phone, national_id,
                event_note, created_at, updated_at)
               VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)""",
            (event_id, customer_ref, "Ayesha Example", "ayesha.cdc@example.test",
             "+1-202-555-0198", "00000-0000000-0", "synthetic insert event", now, now),
        )
        connection.commit()
        print(f"INSERT committed: event_id={event_id}")
        time.sleep(1)

        cursor.execute(
            "UPDATE cdc_demo_events SET event_note=%s, updated_at=%s WHERE event_id=%s",
            ("synthetic update event", now_utc_naive(), event_id),
        )
        connection.commit()
        print(f"UPDATE committed: event_id={event_id}")
        time.sleep(1)

        cursor.execute("DELETE FROM cdc_demo_events WHERE event_id=%s", (event_id,))
        connection.commit()
        print(f"DELETE committed: event_id={event_id}")
        print("Synthetic CDC demo complete. No real customer details were used.")
    except Exception:
        connection.rollback()
        raise
    finally:
        cursor.close()
        connection.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--action", choices=["demo"], default="demo",
                        help="Run a safe synthetic INSERT, UPDATE, DELETE sequence")
    args = parser.parse_args()
    try:
        if args.action == "demo":
            run_demo()
        return 0
    except Exception as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
