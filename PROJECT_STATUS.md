# Secure E-commerce CDC Lakehouse
Last updated: 15 December 2026

## Project Architecture
MySQL 8.4 → Debezium 3.5.2 → Kafka 4.1.2
→ Spark Structured Streaming 3.5.10
→ Delta Lake Bronze / Silver / Gold
→ AWS S3 → Glue → Athena → dbt
→ Airflow orchestration

## Environment
- Repository: Secure-E-commerce-CDC-Lakehouse
- AWS profile: real-ecommerce
- AWS region: ap-southeast-2
- S3 bucket: dani-ecommerce-lakehouse-c4a074b496084920
- Glue database: secure_ecommerce_analytics
- Airflow UI: http://localhost:8082
- Spark: 3.5.10, Java 17, Hadoop client 3.3.4
- dbt Core: 1.12.8
- dbt Athena adapter: 1.11.3

## Completed and Verified

### MySQL / Historical Data
- Olist historical data loaded into 9 MySQL tables.
- Historical ingestion and validation completed.
- Bronze and Silver historical Delta tables verified.
- PII protections implemented for sensitive identifiers and fields.

### Gold Analytics
Five Gold Delta tables:
1. order_facts
2. monthly_sales
3. category_sales
4. seller_performance
5. payment_method_summary

Gold validation: 14/14 checks passed.

### CDC Foundation
- MySQL binlog configured.
- Debezium MySQL connector RUNNING.
- Kafka CDC events verified.
- INSERT, UPDATE and DELETE test events observed.

### AWS
- Historical Bronze, Silver and Gold data uploaded to S3.
- Glue database configured.
- Gold and Silver tables registered.
- Athena queries verified.
- Gold order_facts count verified: 99,441.

### dbt
- 6 dbt models configured.
- dbt debug passed.
- dbt run: all 6 models passed.
- dbt test: PASS=5, WARN=0, ERROR=0.

### Airflow
- Airflow UI working on port 8082.
- ecommerce_platform_health DAG successful after correcting Gold paths.
- lakehouse_quality_dag successful.
- olist_initial_load_dag successful.
- Existing DAGs currently perform verification; full ingestion orchestration is still pending.

### Spark AWS Configuration
- Spark container rebuilt.
- AWS credentials mounted read-only at /root/.aws.
- Profile real-ecommerce verified inside Spark.
- AWS region and S3 bucket configured.
- PII_HASH_SALT present; length verified as 64.
- S3A connector connectivity test NOT YET RUN.

## Next Session: Exact Starting Point

1. Start Docker Compose services using lakehouse and orchestration profiles.
2. Create src/streaming/test_s3a_connection.py.
3. Run the S3A connection test with hadoop-aws:3.3.4.
4. Verify S3 read, temporary write, read-back and delete.
5. Create a separate live Kafka-to-S3 Bronze streaming job.
6. Create an incremental, streaming-safe PII-protected Silver job.
7. Configure checkpoints and duplicate-event protection.
8. Integrate live pipeline monitoring/orchestration with Airflow.

## Important Safety Notes
- Never overwrite existing historical S3 Bronze, Silver or Gold prefixes.
- Use separate live prefixes:
  secure-ecommerce/live/bronze/
  secure-ecommerce/live/silver/
  secure-ecommerce/live/checkpoints/
- Do not reuse the existing batch bronze_to_silver.py script as a continuous streaming job; it uses overwrite semantics.
- Never commit .env, AWS credentials or PII salt to GitHub.
- Do not use docker compose down -v or remove Docker volumes.
- Preserve the old working directory until final repository verification.

## Current Status
Historical lakehouse, AWS analytics, dbt tests and Airflow verification are successful.
Remaining major milestone: Live CDC streaming into AWS S3.
