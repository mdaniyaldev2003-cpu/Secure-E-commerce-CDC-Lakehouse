"""Validate MySQL row counts, key relationships, and geolocation deduplication."""
from __future__ import annotations

import os
from pathlib import Path
import sys
import mysql.connector

ROOT = Path(__file__).resolve().parents[2]
TABLES = ["customers", "sellers", "products", "product_category_translation", "orders",
          "order_items", "payments", "reviews", "geolocation"]


def load_env():
    for line in (ROOT / ".env").read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            k, v = line.split("=", 1)
            os.environ.setdefault(k.strip(), v.strip())


def main():
    load_env()
    conn = mysql.connector.connect(
        host="127.0.0.1", port=int(os.getenv("MYSQL_HOST_PORT", "3308")),
        user=os.environ["MYSQL_APP_USER"], password=os.environ["MYSQL_APP_PASSWORD"],
        database=os.getenv("MYSQL_DATABASE", "ecommerce"),
    )
    failures = []
    try:
        cur = conn.cursor()
        print("MYSQL ROW COUNTS")
        for table in TABLES:
            cur.execute(f"SELECT COUNT(*) FROM `{table}`")
            count = cur.fetchone()[0]
            print(f"{table:32s} {count:>12,}")
        checks = {
            "orders_without_customers": "SELECT COUNT(*) FROM orders o LEFT JOIN customers c ON o.customer_id=c.customer_id WHERE c.customer_id IS NULL",
            "items_without_orders": "SELECT COUNT(*) FROM order_items i LEFT JOIN orders o ON i.order_id=o.order_id WHERE o.order_id IS NULL",
            "items_without_products": "SELECT COUNT(*) FROM order_items i LEFT JOIN products p ON i.product_id=p.product_id WHERE p.product_id IS NULL",
            "items_without_sellers": "SELECT COUNT(*) FROM order_items i LEFT JOIN sellers s ON i.seller_id=s.seller_id WHERE s.seller_id IS NULL",
            "orphan_payments": "SELECT COUNT(*) FROM payments p LEFT JOIN orders o ON p.order_id=o.order_id WHERE o.order_id IS NULL",
            "orphan_reviews": "SELECT COUNT(*) FROM reviews r LEFT JOIN orders o ON r.order_id=o.order_id WHERE o.order_id IS NULL",
            "geolocation_duplicate_hashes": "SELECT COUNT(*) FROM (SELECT row_hash FROM geolocation GROUP BY row_hash HAVING COUNT(*) > 1) d",
        }
        print("\nDATA QUALITY CHECKS (expected: 0)")
        for name, sql in checks.items():
            cur.execute(sql)
            value = cur.fetchone()[0]
            print(f"{name:32s} {value:>8}")
            if value != 0:
                failures.append((name, value))
        cur.close()
    finally:
        conn.close()
    if failures:
        print(f"\nFAILED checks: {failures}", file=sys.stderr)
        return 1
    print("\nAll configured MySQL quality checks passed.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
