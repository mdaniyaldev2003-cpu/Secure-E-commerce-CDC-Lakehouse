import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, current_timestamp, get_json_object
)

KAFKA_BOOTSTRAP = "kafka:19092"
TOPIC_PATTERN = r"ecommerce\.ecommerce\..*"

BRONZE_PATH = "/opt/project/storage/bronze/cdc_events_v2"
CHECKPOINT_PATH = "/opt/project/storage/bronze/checkpoints/cdc_events_v2"

spark = (
    SparkSession.builder
    .appName("SecureEcommerce-Kafka-to-Bronze")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

kafka_stream = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
    .option("subscribePattern", TOPIC_PATTERN)
    .option("startingOffsets", "earliest")
    .option("maxOffsetsPerTrigger", "1000")
    .option("failOnDataLoss", "false")
    .load()
)

raw_events = kafka_stream.select(
    col("topic"),
    col("partition"),
    col("offset"),
    col("timestamp").alias("kafka_timestamp"),
    col("value").cast("string").alias("raw_event")
)

bronze_events = (
    raw_events
    .withColumn("operation", get_json_object("raw_event", "$.payload.op"))
    .withColumn("database_name", get_json_object("raw_event", "$.payload.source.db"))
    .withColumn("table_name", get_json_object("raw_event", "$.payload.source.table"))
    .withColumn("before_data", get_json_object("raw_event", "$.payload.before"))
    .withColumn("after_data", get_json_object("raw_event", "$.payload.after"))
    .withColumn("ingested_at", current_timestamp())
)

query = (
    bronze_events.writeStream
    .format("delta")
    .outputMode("append")
    .option("checkpointLocation", CHECKPOINT_PATH)
    .option("path", BRONZE_PATH)
    .trigger(processingTime="10 seconds")
    .start()
)

print("Kafka to Delta Bronze streaming started.")
query.awaitTermination()
