"""Parse Debezium envelopes, mask synthetic PII with Presidio, append Silver events."""
from __future__ import annotations

import os
from pathlib import Path
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, LongType, MapType
from pyspark.sql.functions import udf
from src.streaming.spark_session import create_spark
from src.pii.detect_and_mask import detect_and_mask


def main():
    root = Path(os.getenv("DELTA_ROOT", "/opt/project/storage"))
    bronze = str(root / "bronze" / "cdc_events")
    silver = str(root / "silver" / "cdc_events")
    checkpoint = str(root / "checkpoints" / "bronze_to_silver")

    envelope_schema = StructType([
        StructField("before", MapType(StringType(), StringType()), True),
        StructField("after", MapType(StringType(), StringType()), True),
        StructField("op", StringType(), True),
        StructField("ts_ms", LongType(), True),
        StructField("source", StructType([
            StructField("db", StringType(), True),
            StructField("table", StringType(), True),
        ]), True),
    ])

    spark = create_spark("delta-bronze-to-silver-cdc")

    @udf(returnType=StringType())
    def mask_value(value, field_name):
        if value is None:
            return None
        masked, _ = detect_and_mask(value, field_name)
        return masked

    def process_batch(batch_df, batch_id):
        parsed = batch_df.withColumn("envelope", F.from_json("payload", envelope_schema))
        after = F.col("envelope.after")
        before = F.col("envelope.before")
        extracted = parsed.select(
            F.col("topic").alias("kafka_topic"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("kafka_timestamp"),
            F.col("envelope.source.db").alias("source_database"),
            F.col("envelope.source.table").alias("source_table"),
            F.col("envelope.op").alias("operation"),
            F.col("envelope.ts_ms").alias("source_ts_ms"),
            F.coalesce(after["event_id"], before["event_id"], after["order_id"], before["order_id"],
                       after["customer_id"], before["customer_id"]).alias("record_id"),
            F.coalesce(after["order_id"], before["order_id"]).alias("order_id"),
            F.coalesce(after["customer_id"], before["customer_id"]).alias("customer_id"),
            F.coalesce(after["customer_ref"], before["customer_ref"]).alias("customer_ref"),
            F.coalesce(after["full_name"], before["full_name"]).alias("full_name_raw"),
            F.coalesce(after["email"], before["email"]).alias("email_raw"),
            F.coalesce(after["phone"], before["phone"]).alias("phone_raw"),
            F.coalesce(after["national_id"], before["national_id"]).alias("national_id_raw"),
            F.coalesce(after["event_note"], before["event_note"]).alias("event_note"),
            F.coalesce(after["order_status"], before["order_status"]).alias("order_status"),
            F.coalesce(after["price"], before["price"]).alias("price"),
            F.coalesce(after["payment_value"], before["payment_value"]).alias("payment_value"),
            F.current_timestamp().alias("processed_at"),
        )
        masked = (extracted
                  .withColumn("full_name", mask_value("full_name_raw", F.lit("full_name")))
                  .withColumn("email", mask_value("email_raw", F.lit("email")))
                  .withColumn("phone", mask_value("phone_raw", F.lit("phone")))
                  .withColumn("national_id", mask_value("national_id_raw", F.lit("national_id")))
                  .drop("full_name_raw", "email_raw", "phone_raw", "national_id_raw"))
        # Transaction identifiers let Delta ignore a retry of the same micro-batch.
        (masked.write.format("delta").mode("append")
         .option("txnAppId", "ecommerce-cdc-silver")
         .option("txnVersion", int(batch_id))
         .save(silver))
        print(f"Silver micro-batch {batch_id} written: {masked.count()} events")

    try:
        stream = spark.readStream.format("delta").load(bronze)
        query = (stream.writeStream.foreachBatch(process_batch)
                 .option("checkpointLocation", checkpoint)
                 .start())
        print(f"Streaming Bronze Delta -> PII-masked Silver Delta: {silver}")
        query.awaitTermination()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
