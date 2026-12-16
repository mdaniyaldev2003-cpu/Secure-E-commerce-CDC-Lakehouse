import argparse
import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, udf, round as spark_round, current_timestamp
from pyspark.sql.types import StringType

sys.path.insert(0, "/opt/project/src")

from pii.detect_and_mask import (
    hash_identifier,
    mask_postal_code,
    redact_text
)

TABLES = [
    "customers", "sellers", "products",
    "product_category_translation", "orders",
    "order_items", "payments", "reviews", "geolocation"
]

HASH_COLUMNS = {
    "customers": ["customer_id", "customer_unique_id"],
    "sellers": ["seller_id"],
    "orders": ["order_id", "customer_id"],
    "order_items": ["order_id", "seller_id"],
    "payments": ["order_id"],
    "reviews": ["review_id", "order_id"]
}

ZIP_COLUMNS = [
    "customer_zip_code_prefix",
    "seller_zip_code_prefix",
    "geolocation_zip_code_prefix"
]

parser = argparse.ArgumentParser()
parser.add_argument("--tables", nargs="+", choices=TABLES, default=TABLES)
args = parser.parse_args()

secret = os.environ.get("PII_HASH_SALT")

if not secret or len(secret) < 32:
    raise RuntimeError("Valid PII_HASH_SALT required")

hash_udf = udf(
    lambda value: hash_identifier(value, secret),
    StringType()
)

mask_udf = udf(mask_postal_code, StringType())
redact_udf = udf(redact_text, StringType())

spark = (
    SparkSession.builder
    .appName("Historical-Silver-PII-Protection")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

for table in args.tables:

    print(f"\nProcessing historical table: {table}")

    source = f"/opt/project/storage/bronze/historical/{table}"
    target = f"/opt/project/storage/silver/historical/{table}"

    df = spark.read.format("delta").load(source)
    original_count = df.count()

    # Hash sensitive identifiers consistently across tables.
    for field in HASH_COLUMNS.get(table, []):
        if field in df.columns:
            df = df.withColumn(field, hash_udf(col(field)))

    # Mask postal code prefixes.
    for field in ZIP_COLUMNS:
        if field in df.columns:
            df = df.withColumn(field, mask_udf(col(field)))

    # Reduce geographic coordinate precision.
    if table == "geolocation":
        for field in ("geolocation_lat", "geolocation_lng"):
            if field in df.columns:
                df = df.withColumn(field, spark_round(col(field), 2))

    # Redact sensitive patterns in review text.
    if table == "reviews":
        for field in ("review_comment_title", "review_comment_message"):
            if field in df.columns:
                df = df.withColumn(field, redact_udf(col(field)))

    df = df.withColumn("_pii_protected", col("_source_table").isNotNull())
    df = df.withColumn("_silver_processed_at", current_timestamp())

    (
        df.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .save(target)
    )

    result = spark.read.format("delta").load(target)
    saved_count = result.count()

    print(f"Source rows: {original_count:,}")
    print(f"Silver rows: {saved_count:,}")

    if original_count != saved_count:
        raise RuntimeError(f"Row count mismatch in {table}")

    print(f"SUCCESS: {table}")

print("\nHistorical Silver processing completed.")
spark.stop()
