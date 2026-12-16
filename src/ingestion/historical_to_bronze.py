import argparse
import os

from pyspark.sql import SparkSession
from pyspark.sql.functions import current_timestamp, lit

TABLES = [
    "customers",
    "sellers",
    "products",
    "product_category_translation",
    "orders",
    "order_items",
    "payments",
    "reviews",
    "geolocation"
]

HOST = os.getenv("MYSQL_HOST", "mysql")
PORT = os.getenv("MYSQL_PORT", "3306")
DATABASE = os.getenv("MYSQL_DATABASE", "ecommerce")
USER = os.getenv("MYSQL_APP_USER")
PASSWORD = os.getenv("MYSQL_APP_PASSWORD")

if not USER or not PASSWORD:
    raise RuntimeError("MySQL credentials are required.")

if DATABASE != "ecommerce":
    raise RuntimeError("Unexpected source database.")

JDBC_URL = (
    f"jdbc:mysql://{HOST}:{PORT}/{DATABASE}"
    "?useSSL=false&allowPublicKeyRetrieval=true&serverTimezone=UTC"
)

parser = argparse.ArgumentParser()
parser.add_argument(
    "--tables",
    nargs="+",
    choices=TABLES,
    default=TABLES
)
args = parser.parse_args()

spark = (
    SparkSession.builder
    .appName("Olist-Historical-MySQL-to-Delta")
    .config("spark.sql.extensions",
            "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

for table in args.tables:

    print(f"\nStarting historical ingestion: {table}")

    df = (
        spark.read
        .format("jdbc")
        .option("url", JDBC_URL)
        .option("driver", "com.mysql.cj.jdbc.Driver")
        .option("dbtable", table)
        .option("user", USER)
        .option("password", PASSWORD)
        .option("fetchsize", "2000")
        .load()
    )

    output = (
        df
        .withColumn("_source_database", lit(DATABASE))
        .withColumn("_source_table", lit(table))
        .withColumn("_ingested_at", current_timestamp())
    )

    target = f"/opt/project/storage/bronze/historical/{table}"

    (
        output.write
        .format("delta")
        .mode("overwrite")
        .save(target)
    )

    saved = spark.read.format("delta").load(target)
    row_count = saved.count()

    print(f"Completed: {table}")
    print(f"Delta rows: {row_count:,}")
    print(f"Destination: {target}")

print("\nHistorical ingestion completed.")

spark.stop()
