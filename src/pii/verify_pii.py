from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, get_json_object, when, length
)

spark = (
    SparkSession.builder
    .appName("Verify-PII-Protection")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .getOrCreate()
)

bronze_path = "/opt/project/storage/bronze/cdc_events_v2"
silver_path = "/opt/project/storage/silver/cdc_events"

bronze = spark.read.format("delta").load(bronze_path)
silver = spark.read.format("delta").load(silver_path)

print("Bronze records:", bronze.count())
print("Silver records:", silver.count())

b = bronze.select(
    col("topic").alias("kafka_topic"),
    col("partition").alias("kafka_partition"),
    col("offset").alias("kafka_offset"),
    get_json_object("raw_event", "$.payload.before.customer_id").alias("original_before"),
    get_json_object("raw_event", "$.payload.after.customer_id").alias("original_after")
)

s = silver.select(
    "kafka_topic",
    "kafka_partition",
    "kafka_offset",
    get_json_object("before_data", "$.customer_id").alias("protected_before"),
    get_json_object("after_data", "$.customer_id").alias("protected_after")
)

comparison = (
    b.join(s, ["kafka_topic", "kafka_partition", "kafka_offset"])
    .select(
        "kafka_offset",
        when(
            col("original_before").isNull(),
            col("protected_before").isNull()
        ).otherwise(
            col("protected_before").isNotNull() &
            (col("original_before") != col("protected_before"))
        ).alias("before_protected"),
        when(
            col("original_after").isNull(),
            col("protected_after").isNull()
        ).otherwise(
            col("protected_after").isNotNull() &
            (col("original_after") != col("protected_after"))
        ).alias("after_protected"),
        length("protected_after").alias("protected_id_length")
    )
    .orderBy("kafka_offset")
)

print("PII protection comparison (original values hidden):")
comparison.show(truncate=False)

spark.stop()
