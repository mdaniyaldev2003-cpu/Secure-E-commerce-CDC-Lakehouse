from pyspark.sql import SparkSession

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

spark = (
    SparkSession.builder
    .appName("Verify-Historical-Bronze")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .getOrCreate()
)

total = 0

for table, expected_count in expected.items():

    path = f"/opt/project/storage/bronze/historical/{table}"

    df = spark.read.format("delta").load(path)
    actual = df.count()

    status = "MATCH" if actual == expected_count else "MISMATCH"

    print(
        f"{table}: expected={expected_count:,}, "
        f"actual={actual:,} -> {status}"
    )

    total += actual

print(f"\nTotal historical rows: {total:,}")

spark.stop()
