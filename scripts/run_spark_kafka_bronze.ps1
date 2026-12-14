$ErrorActionPreference = "Stop"
docker compose --profile lakehouse up -d --build spark
if ($LASTEXITCODE -ne 0) { throw "Spark service failed to start." }
$packages = "io.delta:delta-spark_2.12:3.3.3,org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.10"
Write-Host "Starting Spark Kafka-to-Bronze stream. Keep this terminal open. Start the Silver stream in a second terminal." -ForegroundColor Cyan
docker compose --profile lakehouse exec spark /opt/spark/bin/spark-submit `
    --master local[2] --driver-memory 1200m `
    --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension `
    --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog `
    --conf spark.sql.shuffle.partitions=4 `
    --packages $packages `
    /opt/project/src/streaming/kafka_to_bronze.py
