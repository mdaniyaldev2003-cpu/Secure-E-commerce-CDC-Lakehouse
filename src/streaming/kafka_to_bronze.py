"""Read Debezium Kafka topics and append raw envelopes to Delta Bronze."""
from __future__ import annotations

import os
from pathlib import Path
from pyspark.sql import functions as F
from src.streaming.spark_session import create_spark


def main():
    root = Path(os.getenv("DELTA_ROOT", "/opt/project/storage"))
    bootstrap = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "kafka:19092")
    pattern = os.getenv("KAFKA_TOPIC_PATTERN", r"ecommerce\.ecommerce\..*")
    target = str(root / "bronze" / "cdc_events")
    checkpoint = str(root / "checkpoints" / "kafka_to_bronze")

    spark = create_spark("debezium-kafka-to-delta-bronze")
    try:
        raw = (spark.readStream.format("kafka")
               .option("kafka.bootstrap.servers", bootstrap)
               .option("subscribePattern", pattern)
               .option("startingOffsets", "latest")
               .option("maxOffsetsPerTrigger", "1000")
               .option("failOnDataLoss", "false")
               .load())

        events = raw.select(
            F.col("key").cast("string").alias("message_key"),
            F.col("value").cast("string").alias("payload"),
            F.col("topic"), F.col("partition"), F.col("offset"),
            F.col("timestamp").alias("kafka_timestamp"),
            F.current_timestamp().alias("ingested_at"),
        ).where(F.col("payload").isNotNull())

        query = (events.writeStream.format("delta")
                 .outputMode("append")
                 .option("checkpointLocation", checkpoint)
                 .start(target))
        print(f"Streaming Kafka topics matching {pattern} into {target}")
        query.awaitTermination()
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
