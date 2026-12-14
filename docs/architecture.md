# Architecture

## Data paths

1. **Historical baseline:** Olist CSV files -> Python batch loader -> MySQL 8.4.
2. **Change capture:** MySQL ROW binlog -> Debezium MySQL connector -> Kafka topics.
3. **Raw lake:** Spark Structured Streaming -> Delta Bronze (raw Kafka key/value/topic/partition/offset/timestamps).
4. **Privacy-aware events:** Bronze -> parsed CDC envelopes -> Presidio recognizers -> Delta Silver event log.
5. **Baseline lakehouse:** Spark JDBC reads the nine MySQL tables to Bronze Delta; Silver cleans and deduplicates; Gold creates fact and dimension tables.
6. **Analytics:** dbt models are provided for Athena after the curated tables are published to AWS Glue/Athena.
7. **Operations:** Airflow local health DAG checks MySQL, Debezium connector state and Gold Delta outputs.

## CDC demo table

`cdc_demo_events` is a separate synthetic-only table with generated name/email/phone/CNIC-like fields. It is used to verify INSERT, UPDATE and DELETE without changing the Olist historical rows or using real customer PII.

## Delta layout

```text
storage/
  bronze/
    mysql_snapshot/<table>/
    cdc_events/
  silver/
    snapshot/<table>/
    cdc_events/
  gold/
    fact_order_items/
    dim_customers/
    dim_products/
  checkpoints/
```

## Resource profiles

The default Compose profile starts MySQL, Kafka and Debezium. Spark is under profile `lakehouse`; Airflow is under profile `orchestration`. On a 7.7 GB RAM machine, do not run Spark and Airflow simultaneously. Stop optional services when not in use.
