"""Clean and deduplicate the baseline Bronze Delta tables into Silver."""
from __future__ import annotations

import os
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

PRIMARY_KEYS = {
    "customers": ["customer_id"], "sellers": ["seller_id"],
    "products": ["product_id"], "product_category_translation": ["product_category_name"],
    "orders": ["order_id"], "order_items": ["order_id", "order_item_id"],
    "payments": ["order_id", "payment_sequential"], "reviews": ["review_id"],
    "geolocation": ["row_hash"],
}


def main():
    root = Path(os.getenv("DELTA_ROOT", "/opt/project/storage"))
    spark = (SparkSession.builder.appName("delta-bronze-to-silver-snapshot")
             .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
             .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
             .config("spark.sql.shuffle.partitions", "4").getOrCreate())
    try:
        for table, keys in PRIMARY_KEYS.items():
            source = str(root / "bronze" / "mysql_snapshot" / table)
            target = str(root / "silver" / "snapshot" / table)
            frame = spark.read.format("delta").load(source)
            for field in frame.schema.fields:
                if isinstance(field.dataType, StringType):
                    frame = frame.withColumn(
                        field.name,
                        F.when(F.trim(F.col(field.name)) == "", F.lit(None)).otherwise(F.trim(F.col(field.name)))
                    )
            missing_keys = [key for key in keys if key not in frame.columns]
            if missing_keys:
                raise ValueError(f"{table}: missing primary key columns {missing_keys}")
            frame = frame.dropDuplicates(keys)
            count = frame.count()
            frame.write.format("delta").mode("overwrite").save(target)
            print(f"Silver {table}: {count:,} rows -> {target}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
