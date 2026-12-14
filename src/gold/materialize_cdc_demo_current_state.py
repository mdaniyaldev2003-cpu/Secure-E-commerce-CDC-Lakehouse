"""Rebuild current-state Delta table for the synthetic CDC demo from Silver events.

This job is intentionally scoped to cdc_demo_events. The broader Olist source
baseline is materialized separately by build_gold_tables.py.
"""
from __future__ import annotations

import os
from pathlib import Path
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F


def main():
    root = Path(os.getenv("DELTA_ROOT", "/opt/project/storage"))
    source = str(root / "silver" / "cdc_events")
    target = str(root / "gold" / "cdc_demo_events_current")

    spark = (SparkSession.builder.appName("materialize-cdc-demo-current-state")
             .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
             .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
             .config("spark.sql.shuffle.partitions", "4").getOrCreate())
    try:
        events = (spark.read.format("delta").load(source)
                  .filter(F.col("source_table") == "cdc_demo_events")
                  .filter(F.col("record_id").isNotNull()))

        ordering = Window.partitionBy("record_id").orderBy(
            F.col("source_ts_ms").desc_nulls_last(),
            F.col("kafka_partition").desc(),
            F.col("kafka_offset").desc(),
        )
        latest = (events.withColumn("_rn", F.row_number().over(ordering))
                  .filter(F.col("_rn") == 1)
                  .filter(F.col("operation") != "d")
                  .select(
                      F.col("record_id").alias("event_id"), "customer_ref", "full_name",
                      "email", "phone", "national_id", "processed_at"
                  ))
        latest.write.format("delta").mode("overwrite").save(target)
        print(f"Materialized {latest.count():,} current CDC demo records at {target}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
