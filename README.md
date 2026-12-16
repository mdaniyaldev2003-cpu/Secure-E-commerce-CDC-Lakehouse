# Secure E-commerce CDC Lakehouse

[![Python CI](https://github.com/mdaniyaldev2003-cpu/Secure-E-commerce-CDC-Lakehouse/actions/workflows/ci.yml/badge.svg)](https://github.com/mdaniyaldev2003-cpu/Secure-E-commerce-CDC-Lakehouse/actions)

An end-to-end Data Engineering project that combines historical batch ingestion and real-time Change Data Capture (CDC) with privacy-aware processing, a Delta Lake medallion architecture, and AWS analytics.

## Overview

The project uses the Olist Brazilian E-Commerce dataset as its historical source and MySQL 8.4 as its operational database. Python ingestion scripts load historical records into relational tables. Debezium captures subsequent MySQL binlog changes and publishes them to Apache Kafka. Apache Spark processes historical and streaming data in Delta Lake Bronze, Silver, and Gold layers. Amazon S3 provides data lake storage, AWS Glue maintains catalog metadata, and Amazon Athena provides SQL access. dbt manages analytical SQL models and tests, while Apache Airflow provides pipeline health checks and monitoring.

## Architecture

```mermaid
flowchart TB
    subgraph Batch[Historical batch pipeline]
        A[Olist CSV dataset] --> B[Python ingestion]
        B --> C[(MySQL 8.4)]
        C --> D[Spark historical processing]
        D --> E[Bronze Delta]
        E --> F[Silver Delta and PII protection]
        F --> G[Gold analytics]
    end

    subgraph Streaming[Live CDC pipeline]
        C --> H[MySQL ROW binlog]
        H --> I[Debezium Connect]
        I --> J[Apache Kafka]
        J --> K[Spark Structured Streaming]
        K --> L[S3 Live Bronze Delta]
        L --> M[PII protection and event deduplication]
        M --> N[S3 Live Silver Delta]
    end

    subgraph Analytics[AWS analytics]
        G --> O[Amazon S3]
        N --> O
        O --> P[AWS Glue Data Catalog]
        P --> Q[Amazon Athena]
        Q --> R[dbt models and tests]
    end

    S[Apache Airflow] -. health checks and monitoring .-> C
    S -.-> I
    S -.-> K
    S -.-> G
```

## Key Implementations

### Historical ingestion and lakehouse

- Loaded more than 1.28 million Olist source records into nine MySQL tables.
- Processed 1,000,163 geolocation input rows and retained 738,332 unique records using SHA-256 row hashing.
- Built historical Bronze, Silver, and Gold Delta datasets.
- Implemented selected data-quality checks and PII transformations in the Silver layer.
- Created five Gold analytics datasets: `order_facts`, `monthly_sales`, `category_sales`, `seller_performance`, and `payment_method_summary`.
- Historical Gold validation completed 14 of 14 checks successfully.

### Real-time CDC and streaming

- Configured MySQL ROW-based binary logging and a dedicated Debezium replication user.
- Configured Debezium Connect 3.5.2.Final and Apache Kafka 4.1.2.
- Captured and verified synthetic INSERT, UPDATE, and DELETE events in Kafka.
- Implemented Spark Structured Streaming for Kafka-to-S3 Bronze and Bronze-to-Silver processing.
- Created separate S3 checkpoints for the Bronze and Silver streaming queries.
- Verified S3A read, temporary write, read-back, and delete operations.
- Created live S3 Bronze and Silver Delta outputs.

### Privacy protection

The custom Python privacy module includes:

- HMAC-SHA256 protection for selected customer and seller identifiers.
- Postal-code prefix masking.
- Geolocation coordinate rounding.
- Pattern-based email, CPF, and phone-number redaction in selected review text fields.

The PII hash salt is supplied through local environment configuration. Raw Bronze data may contain source values and should have restricted access. These controls are selected-field transformations, not a certification of regulatory compliance.

### AWS analytics and dbt

- Stored historical Bronze, Silver, and Gold datasets in Amazon S3.
- Registered analytical tables in AWS Glue Data Catalog and queried historical datasets through Athena.
- Built six dbt models across staging, intermediate, and mart layers.
- Completed a dbt run with six successful models and five passing data tests.

### Airflow monitoring

Four DAGs are included:

- `ecommerce_platform_health`
- `lakehouse_quality_dag`
- `olist_initial_load_dag`
- `live_cdc_monitor_dag`

They provide MySQL source checks, Debezium connector validation, historical Delta and Gold checks, and live Spark process/log monitoring. All four DAGs have been manually tested successfully. The live Spark application is started separately; the monitoring DAG checks its status rather than independently launching or supervising the streaming process.

## Technology Stack

| Area | Technologies |
|---|---|
| Programming | Python, SQL, Bash, PowerShell |
| Database | MySQL 8.4 |
| CDC | Debezium Connect 3.5.2.Final |
| Messaging | Apache Kafka 4.1.2 |
| Processing | Apache Spark 3.5.10, PySpark, Structured Streaming |
| Lakehouse | Delta Lake |
| Cloud | Amazon S3, AWS Glue, Amazon Athena, IAM, AWS CLI |
| Transformation | dbt Core, dbt-athena |
| Orchestration and monitoring | Apache Airflow 2.11.1 |
| Development and CI | Docker, Docker Compose, Git, GitHub Actions, Pytest |

## Validation Summary

| Validation | Result |
|---|---|
| Historical MySQL ingestion | Verified |
| Geolocation deduplication | Verified |
| Historical Gold checks | 14/14 passed |
| Debezium connector and task | RUNNING when checked |
| CDC INSERT / UPDATE / DELETE | Observed in Kafka |
| S3A connectivity | Read, write, read-back, and delete passed |
| Live S3 Bronze | Delta output created |
| Live S3 Silver | Delta output created |
| PII Python worker test | Passed |
| dbt models | 6 successful |
| dbt data tests | 5 passed |
| Airflow DAGs | 4 manually tested successfully |
| Python unit tests | 4 passed, 1 skipped |
| GitHub Actions Python CI | Passed in the latest verified run |

## Repository Structure

```text
Secure-E-commerce-CDC-Lakehouse/
â”œâ”€â”€ .github/workflows/       # GitHub Actions CI
â”œâ”€â”€ airflow/dags/            # Airflow health and validation DAGs
â”œâ”€â”€ configs/                 # MySQL and project configuration
â”œâ”€â”€ data/olist/              # Local Olist CSV files (not committed)
â”œâ”€â”€ dbt/                     # Athena sources, staging, intermediate, and marts
â”œâ”€â”€ docker/                  # Docker and MySQL initialization
â”œâ”€â”€ docs/                    # Project documentation
â”œâ”€â”€ scripts/                 # Utility and test scripts
â”œâ”€â”€ src/
â”‚   â”œâ”€â”€ gold/                # Gold analytics and validation
â”‚   â”œâ”€â”€ ingestion/           # Historical ingestion
â”‚   â”œâ”€â”€ pii/                 # Privacy protection
â”‚   â””â”€â”€ streaming/            # Kafka and Spark streaming jobs
â”œâ”€â”€ storage/                 # Local Delta data and logs (not committed)
â”œâ”€â”€ tests/                   # Python unit tests
â”œâ”€â”€ docker-compose.yml
â”œâ”€â”€ Dockerfile.spark
â”œâ”€â”€ Dockerfile.airflow
â”œâ”€â”€ pytest.ini
â””â”€â”€ README.md
```

## Local Setup

### Prerequisites

- Windows 11 with Docker Desktop and WSL2
- Python 3.12 or later
- AWS CLI configured with an IAM profile that has the required project permissions
- Olist CSV files downloaded separately

### 1. Configure environment

Copy `.env.example` to `.env` and configure the required MySQL credentials, application credentials, AWS settings, and PII hash salt. Do not commit `.env` or AWS credentials.

### 2. Add the Olist dataset

Place the required Olist CSV files in `data/olist/`. The dataset is not included in this repository.

### 3. Start Docker services

Start the base services:

```powershell
docker compose --env-file .env up -d
```

Start Spark:

```powershell
docker compose --profile lakehouse --env-file .env up -d --build spark
```

Start Airflow:

```powershell
docker compose --profile orchestration --env-file .env up -d --build airflow
```

### 4. Run Python unit tests

```powershell
python -m pip install -r requirements.txt
python -m pytest -q tests/unit
```

For full historical ingestion, Debezium registration, AWS profile setup, and dbt configuration, follow the project-specific scripts and configuration files in this repository.

## Project Dashboard

The local monitoring dashboard provides service health, streaming status, S3 storage checks, and links to Airflow and dbt documentation.

Start it using START_PROJECT.bat.

## Local Interfaces

- Airflow UI: http://localhost:8082
- Debezium Connect REST API: http://localhost:8083
- dbt Docs (when its local server is running): http://localhost:8081

## Security Notes

- Never commit `.env`, AWS credentials, or the PII hash salt.
- Do not commit downloaded source datasets or generated Delta data.
- Restrict access to raw Bronze data because it can contain original source values.
- Live CDC test records are synthetic.
- Apply least-privilege IAM permissions and appropriate S3 bucket policies.

## Future Improvements

- Provision AWS resources using Terraform.
- Add measured end-to-end latency and throughput benchmarks.
- Expand automated integration tests across MySQL, Kafka, Spark, S3, and Athena.
- Improve automated deployment, stream recovery, and operational alerting.

## Dataset Attribution

Historical source: [Olist Brazilian E-Commerce Public Dataset](https://www.kaggle.com/datasets/olistbr/brazilian-ecommerce).

