"""Manual integration smoke test: run with RUN_INTEGRATION=1 and a live .env."""
import os
import pytest

pytestmark = pytest.mark.skipif(os.getenv("RUN_INTEGRATION") != "1", reason="Set RUN_INTEGRATION=1")


def test_database_connection():
    import mysql.connector
    from pathlib import Path
    root = Path(__file__).resolve().parents[2]
    values = {}
    for line in (root / ".env").read_text(encoding="utf-8").splitlines():
        if line and not line.startswith("#") and "=" in line:
            k, v = line.split("=", 1)
            values[k.strip()] = v.strip()
    conn = mysql.connector.connect(
        host="127.0.0.1", port=int(values.get("MYSQL_HOST_PORT", "3308")),
        user=values["MYSQL_APP_USER"], password=values["MYSQL_APP_PASSWORD"],
        database=values.get("MYSQL_DATABASE", "ecommerce"),
    )
    try:
        cur = conn.cursor()
        cur.execute("SELECT COUNT(*) FROM orders")
        assert cur.fetchone()[0] > 0
        cur.close()
    finally:
        conn.close()
