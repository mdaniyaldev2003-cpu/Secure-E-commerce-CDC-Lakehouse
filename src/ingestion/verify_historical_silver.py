from pyspark.sql import SparkSession
from pyspark.sql.functions import col, length, when

expected = {
    "customers": 99441,
    "sellers": 3095,
    "products": 32951,
    "product_category_translation": 71,
    "orders": 99441,
    "order_items": 112650,
    "payments": 103886,
    "reviews": 98410,
    "geolocation": 738332
}

hash_columns = {
    "customers": ["customer_id", "customer_unique_id"],
    "sellers": ["seller_id"],
    "orders": ["order_id", "customer_id"],
    "order_items": ["order_id", "seller_id"],
    "payments": ["order_id"],
    "reviews": ["review_id", "order_id"]
}

spark = (
    SparkSession.builder
    .appName("Verify-Historical-Silver")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .getOrCreate()
)

total = 0
all_passed = True

for table, expected_count in expected.items():
    path = f"/opt/project/storage/silver/historical/{table}"
    df = spark.read.format("delta").load(path)

    actual = df.count()
    total += actual

    bad_hashes = 0
    for field in hash_columns.get(table, []):
        bad_hashes += (
            df.filter(
                col(field).isNotNull() &
                (length(col(field)) != 64)
            ).count()
        )

    passed = actual == expected_count and bad_hashes == 0
    all_passed = all_passed and passed

    print(
        f"{table}: rows={actual:,}, "
        f"expected={expected_count:,}, "
        f"invalid_hashes={bad_hashes}, "
        f"{'PASS' if passed else 'FAIL'}"
    )

print(f"\nTotal Silver records: {total:,}")
print("OVERALL:", "PASS" if all_passed else "FAIL")

spark.stop()

if not all_passed:
    raise SystemExit("Historical Silver verification failed.")
