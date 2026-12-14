# Secure E-commerce CDC Lakehouse

GitHub repository: https://github.com/mdaniyaldev2003-cpu/Secure-E-commerce-CDC-Lakehouse

**Project status: implementation in progress; verified local base and CDC infrastructure.** This repository builds a MySQL -> Debezium -> Kafka -> Spark -> Delta Lake pipeline for the Olist Brazilian E-Commerce dataset, adds PII masking for a synthetic CDC demo table, and includes Airflow health checks and dbt Athena models.

> The MySQL ingestion and Kafka/Debezium infrastructure have been run on the developer's Windows/Docker machine. Connector registration, actual CDC event validation, Spark/Delta jobs, Presidio streaming, Airflow, AWS/Athena and dbt still require local execution and evidence. Do not present those stages as already verified.

## What is already verified

- Nine MySQL source tables were created and populated from Olist CSV files.
- Eight source CSVs were loaded with a Python batch loader.
- Geolocation ingestion processed 1,000,163 records and stored 738,332 unique exact rows using SHA-256 hashes.
- The geolocation duplicate re-run test produced zero additional inserts; stored hashes were unique and checked fields had zero nulls.
- MySQL ROW binlogging and FULL row image/metadata were verified.
- A dedicated Debezium user and replication permissions were created.
- Kafka 4.1.2 and Debezium Connect 3.5.2.Final were started; the MySQL connector plugin was confirmed through the Connect REST API.

## Architecture

```mermaid
flowchart TD
  A[Olist CSV files] --> B[Python batch ingestion]
  B --> C[(MySQL 8.4 source tables)]
  C --> D[ROW binlog]
  D --> E[Debezium MySQL connector]
  E --> F[Kafka topics]
  F --> G[Spark Structured Streaming]
  G --> H[Delta Bronze raw CDC]
  H --> I[Presidio PII masking]
  I --> J[Delta Silver CDC events]
  C --> K[Spark JDBC baseline snapshot]
  K --> L[Delta Bronze snapshot]
  L --> M[Silver cleaned tables]
  M --> N[Gold facts and dimensions]
  N --> O[Athena / dbt models]
  P[Airflow health DAG] -. checks .-> C
  P -. checks .-> E
  P -. checks .-> N
```

## Technology stack

- Python, MySQL 8.4, Apache Kafka 4.1.2, Debezium Connect 3.5.2.Final
- Apache Spark 3.5.10, Delta Lake 3.3.3
- Microsoft Presidio Analyzer + Anonymizer (custom regex recognizers; installed in the Spark image; optional local test dependencies)
- Apache Airflow 2.11.1 (optional, local SequentialExecutor profile)
- dbt-athena models (AWS integration phase)
- Docker Compose, Pytest

Delta 3.3.x is compatible with Spark 3.5.x according to the Delta compatibility matrix. The Spark profile uses the official Apache Spark 3.5.10 Java 17/Python 3 image.

## Repository layout

```text
configs/                MySQL, Spark and Debezium configuration templates
docker/mysql/init/     MySQL source schema + synthetic CDC demo table migration
src/ingestion/          Olist batch loaders
src/generators/         Synthetic INSERT/UPDATE/DELETE generator
src/streaming/          MySQL snapshot, Kafka Bronze, Delta Silver jobs
src/pii/                Presidio detection and masking helpers
src/gold/               Gold fact/dimension and CDC current-state builders
src/quality/            MySQL data quality checks
src/cloud/              Optional S3 publishing helper
airflow/dags/           Platform health DAG
dbt/                    Athena sources, staging and mart models
scripts/                PowerShell setup, registration, event, Spark and GitHub publish runners
tests/                  Unit and opt-in integration tests
docs/                   Architecture, status, runbook and privacy notes
```

## Quick start

See [`docs/runbook.md`](docs/runbook.md) for complete PowerShell steps. Install optional local PII dependencies with `pip install -r requirements-pii.txt`; see [`docs/github-publish.md`](docs/github-publish.md) to publish the source tree. Summary:

1. Copy `.env.example` to `.env`, replace all passwords, and keep `.env` private.
2. Put the nine Olist CSVs into `data/olist/` (not committed).
3. Create a Python venv and install `requirements.txt`.
4. Start MySQL and load the Olist data if this is a fresh installation.
5. Start Kafka and Debezium, apply the CDC demo migration, register the connector and validate synthetic events.
6. Start the optional Spark profile to create Delta Bronze/Silver/Gold tables and run the CDC streams.
7. Start optional Airflow only after Gold tables exist.
8. Configure AWS S3/Glue/Athena before running the dbt Athena models.

## Resource note

The development PC has about 7.7 GB RAM. Spark and Airflow are optional Compose profiles; avoid running both at the same time. The default profile keeps the MySQL/Kafka/Debezium base stack. See runbook for start/stop commands.

## Dataset

The [Olist Brazilian E-Commerce Public Dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce) is downloaded separately by each developer. See [`ATTRIBUTION.md`](ATTRIBUTION.md). The CSVs are excluded from this repository.

## Security

Never commit `.env`, AWS credentials, CSV datasets, raw Bronze payloads, Delta tables or checkpoints. Bronze may contain sensitive event fields; keep it private. PII demonstration values are synthetic only. Presidio detection patterns are a learning implementation and are not a compliance guarantee.
