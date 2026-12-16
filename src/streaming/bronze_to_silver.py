import os
import sys

sys.path.insert(0, "/opt/project/src")

from pii.detect_and_mask import protect_cdc_payload

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, when, lower, trim, concat_ws,
    sha2, get_json_object, coalesce, lit, udf
)
from pyspark.sql.types import StringType

BRONZE_PATH = "/opt/project/storage/bronze/cdc_events_v2"
SILVER_PATH = "/opt/project/storage/silver/cdc_events"

PII_HASH_SALT = os.environ.get("PII_HASH_SALT")

if not PII_HASH_SALT or len(PII_HASH_SALT) < 32:
    raise RuntimeError("Valid PII_HASH_SALT is required")


spark = (
    SparkSession.builder
    .appName("Secure-Bronze-to-Silver")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .config("spark.sql.shuffle.partitions", "4")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

protect_udf = udf(
    lambda payload, table: protect_cdc_payload(
        payload, table, PII_HASH_SALT
    ),
    StringType()
)

bronze = spark.read.format("delta").load(BRONZE_PATH)
print("Bronze records:", bronze.count())

valid = (
    bronze
    .filter(col("operation").isin("c", "u", "d", "r"))
    .filter(col("database_name").isNotNull())
    .filter(col("table_name").isNotNull())
)

parsed = (
    valid
    .withColumn("source_file", get_json_object("raw_event", "$.payload.source.file"))
    .withColumn("source_pos", get_json_object("raw_event", "$.payload.source.pos"))
    .withColumn("source_row", get_json_object("raw_event", "$.payload.source.row"))
    .withColumn("source_gtid", get_json_object("raw_event", "$.payload.source.gtid"))
)

source_identity = sha2(
    concat_ws(
        "|",
        col("database_name"),
        col("table_name"),
        col("source_file"),
        col("source_pos"),
        coalesce(col("source_row"), lit("0")),
        col("operation")
    ),
    256
)

kafka_identity = sha2(
    concat_ws(
        "|",
        col("topic"),
        col("partition").cast("string"),
        col("offset").cast("string")
    ),
    256
)

keyed = parsed.withColumn(
    "event_id",
    when(
        col("source_file").isNotNull() & col("source_pos").isNotNull(),
        source_identity
    ).otherwise(kafka_identity)
)

valid_count = keyed.count()

duplicate_count = (
    keyed.groupBy("event_id")
    .count()
    .filter(col("count") > 1)
    .count()
)

deduplicated = keyed.dropDuplicates(["event_id"])

protected = (
    deduplicated
    .withColumn(
        "before_data",
        protect_udf(col("before_data"), col("table_name"))
    )
    .withColumn(
        "after_data",
        protect_udf(col("after_data"), col("table_name"))
    )
)

silver = protected.select(
    "event_id",
    col("topic").alias("kafka_topic"),
    col("partition").alias("kafka_partition"),
    col("offset").alias("kafka_offset"),
    col("kafka_timestamp").alias("event_timestamp"),
    "source_file",
    "source_pos",
    "source_row",
    "source_gtid",
    col("database_name").alias("source_database"),
    lower(trim(col("table_name"))).alias("source_table"),
    col("operation").alias("operation_code"),
    when(col("operation") == "c", "INSERT")
    .when(col("operation") == "u", "UPDATE")
    .when(col("operation") == "d", "DELETE")
    .when(col("operation") == "r", "SNAPSHOT_READ")
    .alias("operation_name"),
    "before_data",
    "after_data",
    "ingested_at"
)

print("Valid events:", valid_count)
print("Duplicate identities:", duplicate_count)
print("Records after deduplication:", silver.count())

(
    silver.write
    .format("delta")
    .mode("overwrite")
    .option("overwriteSchema", "true")
    .save(SILVER_PATH)
)

result = spark.read.format("delta").load(SILVER_PATH)

print("Protected Silver data:")
result.select(
    "source_table",
    "operation_name",
    "before_data",
    "after_data"
).orderBy("kafka_offset").show(truncate=False)

print("Operation counts:")
result.groupBy("operation_name").count().show()

spark.stop()
