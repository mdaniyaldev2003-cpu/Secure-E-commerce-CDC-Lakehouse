"""Materialize the already-loaded MySQL baseline into local Delta Bronze tables."""
from __future__ import annotations

import os
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

TABLES = [
    "customers", "sellers", "products", "product_category_translation",
    "orders", "order_items", "payments", "reviews", "geolocation",
]


def main():
    root = Path(os.getenv("DELTA_ROOT", "/opt/project/storage"))
    host = os.getenv("MYSQL_HOST", "mysql")
    port = os.getenv("MYSQL_PORT", "3306")
    database = os.getenv("MYSQL_DATABASE", "ecommerce")
    user = os.environ["MYSQL_APP_USER"]
    password = os.environ["MYSQL_APP_PASSWORD"]
    url = (f"jdbc:mysql://{host}:{port}/{database}?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC")

    spark = (SparkSession.builder.appName("mysql-baseline-to-delta-bronze")
             .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
             .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
             .config("spark.sql.shuffle.partitions", "4").getOrCreate())
    props = {"user": user, "password": password, "driver": "com.mysql.cj.jdbc.Driver", "fetchsize": "1000"}
    try:
        for table in TABLES:
            print(f"Reading MySQL table: {table}")
            frame = spark.read.jdbc(url=url, table=table, properties=props)
            count = frame.count()
            target = str(root / "bronze" / "mysql_snapshot" / table)
            frame.write.format("delta").mode("overwrite").save(target)
            print(f"Wrote {count:,} rows to {target}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
