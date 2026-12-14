$ErrorActionPreference = "Stop"
docker compose --profile lakehouse up -d --build spark
if ($LASTEXITCODE -ne 0) { throw "Spark service failed to start." }

$packages = "io.delta:delta-spark_2.12:3.3.3,com.mysql:mysql-connector-j:9.1.0"
docker compose --profile lakehouse exec spark /opt/spark/bin/spark-submit `
    --master local[2] `
    --driver-memory 1200m `
    --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension `
    --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog `
    --conf spark.sql.shuffle.partitions=4 `
    --packages $packages `
    /opt/project/src/streaming/mysql_snapshot_to_delta.py
if ($LASTEXITCODE -ne 0) { throw "MySQL-to-Delta snapshot failed." }

docker compose --profile lakehouse exec spark /opt/spark/bin/spark-submit `
    --master local[2] --driver-memory 1200m `
    --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension `
    --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog `
    --conf spark.sql.shuffle.partitions=4 `
    --packages "io.delta:delta-spark_2.12:3.3.3" `
    /opt/project/src/streaming/transform_snapshot_to_silver.py
if ($LASTEXITCODE -ne 0) { throw "Silver snapshot transformation failed." }

docker compose --profile lakehouse exec spark /opt/spark/bin/spark-submit `
    --master local[2] --driver-memory 1200m `
    --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension `
    --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog `
    --conf spark.sql.shuffle.partitions=4 `
    --packages "io.delta:delta-spark_2.12:3.3.3" `
    /opt/project/src/gold/build_gold_tables.py
if ($LASTEXITCODE -ne 0) { throw "Gold table build failed." }
Write-Host "Snapshot, Silver, and Gold jobs completed." -ForegroundColor Green
