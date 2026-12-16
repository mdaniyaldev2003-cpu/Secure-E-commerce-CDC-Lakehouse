from pyspark.sql import SparkSession

PATH = "/opt/project/storage/silver/cdc_events"

spark = (
    SparkSession.builder
    .appName("Secure-Silver-Vacuum")
    .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
    .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .config("spark.databricks.delta.retentionDurationCheck.enabled", "false")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

table = spark.read.format("delta").load(PATH)

print("Silver records before cleanup:", table.count())

print("Removing obsolete, unreferenced Parquet files.")

spark.sql(
    f"VACUUM delta.`{PATH}` RETAIN 0 HOURS"
).show(truncate=False)

print("Silver records after cleanup:",
      spark.read.format("delta").load(PATH).count())

spark.stop()
