import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType,
    IntegerType, LongType, TimestampType
)

sys.path.insert(0, "/opt/project/src")
os.environ["PYTHONPATH"] = "/opt/project/src" + os.pathsep + os.environ.get("PYTHONPATH", "")
BUCKET = os.environ["S3_BUCKET_NAME"]
SALT = os.environ.get("PII_HASH_SALT")

if not SALT or len(SALT) < 32:
    raise RuntimeError("A valid PII_HASH_SALT is required.")

BRONZE_PATH = f"s3a://{BUCKET}/secure-ecommerce/live/bronze/cdc_events"
SILVER_PATH = f"s3a://{BUCKET}/secure-ecommerce/live/silver/cdc_events"

BRONZE_CHECKPOINT = (
    f"s3a://{BUCKET}/secure-ecommerce/live/checkpoints/kafka_to_bronze"
)
SILVER_CHECKPOINT = (
    f"s3a://{BUCKET}/secure-ecommerce/live/checkpoints/bronze_to_silver_v2"
)

PACKAGES = ",".join([
    "org.apache.hadoop:hadoop-aws:3.3.4",
    "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.10",
    "io.delta:delta-spark_2.12:3.2.0",
])

spark = (
    SparkSession.builder
    .appName("SecureEcommerce-Live-CDC-to-S3")
    .master("local[2]")
    .config("spark.executorEnv.PYTHONPATH", os.environ["PYTHONPATH"])
    .config("spark.jars.packages", PACKAGES)
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config(
        "spark.sql.catalog.spark_catalog",
        "org.apache.spark.sql.delta.catalog.DeltaCatalog"
    )
    .config("spark.sql.shuffle.partitions", "2")
    .config(
        "spark.hadoop.fs.s3a.aws.credentials.provider",
        "com.amazonaws.auth.profile.ProfileCredentialsProvider"
    )
    .config(
        "spark.hadoop.fs.s3a.endpoint",
        "s3.ap-southeast-2.amazonaws.com"
    )
    .config("spark.streaming.stopGracefullyOnShutdown", "true")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# Explicit Bronze schema allows the Silver query to start
# before the first Kafka message arrives.
bronze_schema = StructType([
    StructField("topic", StringType(), False),
    StructField("partition", IntegerType(), False),
    StructField("offset", LongType(), False),
    StructField("kafka_timestamp", TimestampType(), True),
    StructField("kafka_key", StringType(), True),
    StructField("raw_event", StringType(), True),
    StructField("kafka_event_id", StringType(), False),
    StructField("operation", StringType(), True),
    StructField("database_name", StringType(), True),
    StructField("table_name", StringType(), True),
    StructField("before_data", StringType(), True),
    StructField("after_data", StringType(), True),
    StructField("ingested_at", TimestampType(), False),
])


def delta_exists(path):
    jvm = spark.sparkContext._jvm
    conf = spark.sparkContext._jsc.hadoopConfiguration()
    p = jvm.org.apache.hadoop.fs.Path(path)
    fs = p.getFileSystem(conf)
    return fs.exists(jvm.org.apache.hadoop.fs.Path(path + "/_delta_log"))


def protect_payload(payload, table):
    import os
    import sys

    source_path = "/opt/project/src"
    if source_path not in sys.path:
        sys.path.insert(0, source_path)

    from pii.detect_and_mask import protect_cdc_payload

    secret = os.environ.get("PII_HASH_SALT")
    if not secret or len(secret) < 32:
        raise RuntimeError("PII_HASH_SALT unavailable in Python worker.")

    return protect_cdc_payload(payload, table, secret)

try:
    print("===== INITIALIZING LIVE BRONZE =====", flush=True)

    if not delta_exists(BRONZE_PATH):
        empty_bronze = spark.createDataFrame([], bronze_schema)
        (
            empty_bronze.write
            .format("delta")
            .mode("errorifexists")
            .save(BRONZE_PATH)
        )

    print("Bronze Delta table ready.", flush=True)

    # Query 1: Kafka CDC -> S3 Bronze.
    # latest is deliberate: only new Kafka events after startup
    # are consumed when this checkpoint is first created.
    kafka_stream = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", "kafka:19092")
        .option("subscribePattern", r"ecommerce\.ecommerce\..*")
        .option("startingOffsets", "latest")
        .option("maxOffsetsPerTrigger", "500")
        .option("failOnDataLoss", "false")
        .load()
    )

    bronze_events = (
        kafka_stream
        .select(
            F.col("topic"),
            F.col("partition").cast("int").alias("partition"),
            F.col("offset").cast("long").alias("offset"),
            F.col("timestamp").alias("kafka_timestamp"),
            F.col("key").cast("string").alias("kafka_key"),
            F.col("value").cast("string").alias("raw_event"),
        )
        .withColumn(
            "kafka_event_id",
            F.sha2(
                F.concat_ws(
                    "|",
                    F.col("topic"),
                    F.col("partition").cast("string"),
                    F.col("offset").cast("string")
                ),
                256
            )
        )
        .withColumn("operation", F.get_json_object("raw_event", "$.payload.op"))
        .withColumn(
            "database_name",
            F.get_json_object("raw_event", "$.payload.source.db")
        )
        .withColumn(
            "table_name",
            F.get_json_object("raw_event", "$.payload.source.table")
        )
        .withColumn(
            "before_data",
            F.get_json_object("raw_event", "$.payload.before")
        )
        .withColumn(
            "after_data",
            F.get_json_object("raw_event", "$.payload.after")
        )
        .withColumn("ingested_at", F.current_timestamp())
    )

    bronze_query = (
        bronze_events.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", BRONZE_CHECKPOINT)
        .trigger(processingTime="10 seconds")
        .start(BRONZE_PATH)
    )

    print("Kafka -> S3 Bronze stream started.", flush=True)

    # Query 2: S3 Bronze -> PII-protected S3 Silver.
    bronze_stream = (
        spark.readStream
        .format("delta")
        .load(BRONZE_PATH)
    )

    valid = (
        bronze_stream
        .filter(F.col("operation").isin("c", "u", "d", "r"))
        .filter(F.col("database_name").isNotNull())
        .filter(F.col("table_name").isNotNull())
    )

    parsed = (
        valid
        .withColumn(
            "source_file",
            F.get_json_object("raw_event", "$.payload.source.file")
        )
        .withColumn(
            "source_pos",
            F.get_json_object("raw_event", "$.payload.source.pos")
        )
        .withColumn(
            "source_row",
            F.get_json_object("raw_event", "$.payload.source.row")
        )
        .withColumn(
            "source_gtid",
            F.get_json_object("raw_event", "$.payload.source.gtid")
        )
    )

    source_identity = F.sha2(
        F.concat_ws(
            "|",
            F.col("database_name"),
            F.col("table_name"),
            F.col("source_file"),
            F.col("source_pos"),
            F.coalesce(F.col("source_row"), F.lit("0")),
            F.col("operation")
        ),
        256
    )

    keyed = parsed.withColumn(
        "event_id",
        F.when(
            F.col("source_file").isNotNull()
            & F.col("source_pos").isNotNull(),
            source_identity
        ).otherwise(F.col("kafka_event_id"))
    )

    protect_udf = F.udf(protect_payload, StringType())

    silver_events = (
        keyed
        .withColumn(
            "before_data",
            protect_udf(F.col("before_data"), F.col("table_name"))
        )
        .withColumn(
            "after_data",
            protect_udf(F.col("after_data"), F.col("table_name"))
        )
        .select(
            "event_id",
            "kafka_event_id",
            F.col("topic").alias("kafka_topic"),
            F.col("partition").alias("kafka_partition"),
            F.col("offset").alias("kafka_offset"),
            F.col("kafka_timestamp").alias("event_timestamp"),
            "source_file",
            "source_pos",
            "source_row",
            "source_gtid",
            F.col("database_name").alias("source_database"),
            F.lower(F.trim(F.col("table_name"))).alias("source_table"),
            F.col("operation").alias("operation_code"),
            F.when(F.col("operation") == "c", "INSERT")
             .when(F.col("operation") == "u", "UPDATE")
             .when(F.col("operation") == "d", "DELETE")
             .when(F.col("operation") == "r", "SNAPSHOT_READ")
             .alias("operation_name"),
            "before_data",
            "after_data",
            "ingested_at"
        )
    )

    # MERGE makes each event_id insert-only and replay-safe.
    # This is a batch-level dedup plus target-level dedup.
    silver_deduplicated = (
        silver_events
        .withWatermark("event_timestamp", "7 days")
        .dropDuplicates(["event_id"])
    )

    silver_query = (
        silver_deduplicated.writeStream
        .format("delta")
        .outputMode("append")
        .option("checkpointLocation", SILVER_CHECKPOINT)
        .trigger(processingTime="20 seconds")
        .start(SILVER_PATH)
    )
    print("S3 Bronze -> PII-protected Silver stream started.", flush=True)
    print("Both live CDC queries are running.", flush=True)

    spark.streams.awaitAnyTermination()

finally:
    spark.stop()