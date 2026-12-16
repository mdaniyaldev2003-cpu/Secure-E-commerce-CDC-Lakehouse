from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("Verify-Bronze-CDC")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .getOrCreate()
)

path = "/opt/project/storage/bronze/cdc_events_v2"

df = spark.read.format("delta").load(path)

print("Total Bronze Events:", df.count())

df.select(
    "topic",
    "offset",
    "operation",
    "database_name",
    "table_name",
    "before_data",
    "after_data"
).orderBy("offset").show(truncate=False)

spark.stop()
