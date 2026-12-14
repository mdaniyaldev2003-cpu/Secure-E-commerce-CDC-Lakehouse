$ErrorActionPreference = "Stop"
docker compose --profile lakehouse up -d --build spark
if ($LASTEXITCODE -ne 0) { throw "Spark service failed to start." }
docker compose --profile lakehouse exec spark /opt/spark/bin/spark-submit `
    --master local[2] --driver-memory 1200m `
    --conf spark.sql.extensions=io.delta.sql.DeltaSparkSessionExtension `
    --conf spark.sql.catalog.spark_catalog=org.apache.spark.sql.delta.catalog.DeltaCatalog `
    --conf spark.sql.shuffle.partitions=4 `
    --packages "io.delta:delta-spark_2.12:3.3.3" `
    /opt/project/src/gold/materialize_cdc_demo_current_state.py
if ($LASTEXITCODE -ne 0) { throw "CDC demo current-state materialization failed." }
Write-Host "CDC demo current-state Delta table rebuilt." -ForegroundColor Green
