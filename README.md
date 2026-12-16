# Secure E-commerce CDC Lakehouse

An end-to-end data engineering project built around the Olist e-commerce dataset. It combines historical batch ingestion and analytics with a separate change-data-capture (CDC) path using MySQL binlogs, Debezium, Kafka, Spark Structured Streaming, and an AWS S3-based Delta Lake. The project also demonstrates medallion-style data modeling, dbt transformations, data-quality checks, PII protection, and Airflow-based pipeline monitoring.

> **Project scope:** This is a locally operated portfolio/lab implementation using a public historical dataset and synthetic CDC test events. It is not a production e-commerce platform. Historical analytics and live CDC are separate paths and are validated separately below.

## Architecture

```mermaid
flowchart TB
    subgraph HIST[Historical batch analytics]
        A[Olist CSV files] --> B[Python chunked ingestion]
        B --> C[(MySQL 8.4)]
        C --> D[Spark batch transformations]
        D --> E[Delta Bronze]
        E --> F[Delta Silver]
        F --> G[Delta Gold marts]
        G --> H[Amazon S3]
        H --> I[AWS Glue Data Catalog]
        I --> J[Amazon Athena]
        J --> K[dbt-athena models and tests]
    end
    subgraph LIVE[Live CDC demonstration]
        C -->|MySQL binlog| L[Debezium MySQL connector]
        L --> M[Apache Kafka]
        M --> N[Spark Structured Streaming]
        N --> O[S3 live Bronze Delta]
        O --> P[PII protection and deduplication]
        P --> Q[S3 live Silver Delta]
    end
    R[Apache Airflow] -.-> S[Batch quality and platform checks]
    R -.-> T[CDC health monitoring]
    S -.-> C
    T -.-> L
```

## Technology stack

| Area | Technologies | Responsibility |
|---|---|---|
| Source data | Olist public e-commerce CSV dataset | Historical orders, customers, sellers, products, payments, reviews, and geolocation |
| Ingestion | Python, MySQL 8.4 | Chunked loading into relational source tables |
| CDC | MySQL binlog, Debezium 3.5.2.Final, Kafka 4.1.2 | Captures and transports row-level changes |
| Processing | Apache Spark 3.5.10, PySpark, Delta Lake | Historical transformations and live Bronze/Silver processing |
| Data lake | Amazon S3 | Stores historical and live Delta datasets |
| Catalog and SQL | AWS Glue Data Catalog, Amazon Athena | Catalogs and queries S3 datasets |
| Analytics engineering | dbt Core, dbt-athena | Builds analytical models and runs data tests |
| Orchestration and monitoring | Apache Airflow 2.11.1, LocalExecutor | Batch checks, data-quality checks, and platform/CDC monitoring |
| Runtime and tools | Docker Compose, Python, GitHub Actions | Local service runtime, development, and CI checks |

## Data layers

### Historical datasets

The historical processing path follows a Bronze/Silver/Gold pattern:

- **Bronze:** source-aligned Delta data loaded from the MySQL tables.
- **Silver:** cleaned and standardized datasets, including deduplication and typed fields.
- **Gold:** analytics-ready fact and aggregate tables.

The validated Gold tables include:

| Gold table | Validated row count |
|---|---:|
| `order_facts` | 99,441 |
| `monthly_sales` | 25 |
| `category_sales` | 74 |
| `seller_performance` | 3,095 |
| `payment_method_summary` | 5 |

### Live CDC datasets

Live CDC output is stored separately from the historical data:

```text
s3://<your-bucket>/secure-ecommerce/live/bronze/cdc_events/
s3://<your-bucket>/secure-ecommerce/live/silver/cdc_events/
s3://<your-bucket>/secure-ecommerce/live/checkpoints/
```

The Spark streaming application writes Kafka events to the live Bronze Delta path, then applies the PII transformation and writes the Silver path. Checkpoints are stored in S3 so the streaming queries can resume from their committed progress. Do not delete the checkpoint folders while the stream is expected to resume from its previous offsets.

## Implemented processing

### Historical ingestion and analytics

1. Python loads the Olist CSV source data into nine MySQL tables using chunked ingestion.
2. Spark reads the relational data and builds historical Bronze, Silver, and Gold Delta datasets.
3. Historical Delta data is uploaded to S3 and registered in AWS Glue.
4. Athena queries the registered datasets.
5. dbt-athena builds the analytics models and executes configured data tests.

### Live CDC path

1. MySQL row-based binary logging provides the change stream.
2. Debezium's MySQL connector captures database changes and publishes them to Kafka topics.
3. Spark Structured Streaming consumes Kafka records and appends them to the live Bronze Delta path.
4. A second streaming query reads the Bronze output, applies PII transformations, and writes live Silver Delta records.

The CDC smoke test used a dedicated test table and exercised **INSERT, UPDATE, and DELETE** operations. The corresponding create (`c`), update (`u`), and delete (`d`) events were observed in Kafka. S3 live Bronze and Silver Delta output files were also observed. A live Silver Athena row-count result is not claimed as a completed validation in this README.

## PII protection

The live Silver transformation includes the following protections:

- Customer and seller identifiers are pseudonymized using HMAC-SHA256 with a secret salt supplied through the runtime environment.
- Postal codes are partially masked.
- Latitude and longitude values are rounded to reduce location precision.
- Review text is scanned for email, CPF, and phone-like patterns and matching values are redacted.

The HMAC salt and all credentials must remain outside source control. HMAC pseudonymization is not the same as irreversible anonymization; access to the salt must be restricted.

## Airflow workflows

The repository contains four DAGs:

| DAG | Purpose |
|---|---|
| `ecommerce_platform_health` | Checks the health of the local data platform |
| `lakehouse_quality_dag` | Runs historical lakehouse/data-quality verification |
| `olist_initial_load_dag` | Handles or validates the initial Olist loading workflow |
| `live_cdc_monitor_dag` | Monitors the live CDC process and its health indicators |

**Orchestration boundary:** The long-running Spark CDC application is started separately from Airflow in the current setup. The monitoring DAG checks the running process/log state; it should not be described as automatically launching and managing the streaming application end to end.

## Validation evidence

The following results were observed during local project validation:

| Validation | Result |
|---|---:|
| Olist source rows loaded across nine MySQL tables | 1,288,277 |
| Geolocation input records | 1,000,163 |
| Unique geolocation records after deduplication | 738,332 |
| Gold data-quality checks | 14/14 passed |
| `order_facts` queried through Athena | 99,441 rows |
| dbt models built | 6 successful |
| dbt tests | 5 passed |
| Airflow DAGs manually tested | 4 successful |
| Local Python unit tests | 4 passed, 1 skipped |
| CDC Kafka operations observed | INSERT, UPDATE, DELETE |
| Live Delta output | Bronze and Silver paths created in S3 |

These are project test results from the stated local validation runs, not production SLAs or benchmark claims. Historical Athena results are verified; live Silver Athena aggregate counts are intentionally not represented as verified here.

## Local services and project controls

The repository includes Windows start/stop scripts and a local monitoring dashboard. The expected local interfaces are:

| Service | Local URL |
|---|---|
| Project monitoring dashboard | http://localhost:8501 |
| Apache Airflow | http://localhost:8082 |
| dbt documentation site | http://localhost:8081 |
| Debezium REST API | http://localhost:8083 |

Use the repository's `START_PROJECT.bat` and `STOP_PROJECT.bat` after configuring the local environment. The stop script should stop application services without deleting Docker volumes or S3 data. Avoid `docker compose down -v` unless intentionally resetting disposable local metadata volumes.

## AWS configuration

The project was validated with AWS region `ap-southeast-2` and a named AWS CLI profile. Configure your own profile and bucket; do not copy another user's bucket name or credentials.

```powershell
aws configure --profile real-ecommerce
aws sts get-caller-identity --profile real-ecommerce
```

Set the repository's required values in your local environment file or Docker Compose environment, including the AWS profile/region, S3 bucket name, Glue database, Athena databases, and query-results prefix. The exact variable defaults are defined in the Compose configuration and project settings files.

The IAM identity needs only the S3, Glue, and Athena permissions required by the operations you run. Never commit `.env`, AWS credential files, access keys, secret salts, or account-specific policy files.

## Reproducing the environment

1. Install Docker Desktop with WSL2 integration and ensure sufficient memory is assigned to Docker.
2. Install and configure the AWS CLI; create a local named profile and verify it with `aws sts get-caller-identity`.
3. Create a private local environment file using the variable names expected by the repository's Docker Compose configuration.
4. Confirm that the S3 bucket exists in the configured region and that the AWS identity has access to S3, Glue, and Athena.
5. Start the stack using the repository's Windows start script or the Docker Compose configuration.
6. Verify container health, Airflow DAG status, and the local dashboard before starting the CDC test.
7. Run the historical validation and CDC smoke test separately; use the validation table above as the expected historical baseline.

For the exact local commands and service names, use the current `docker-compose.yml`, Dockerfiles, and scripts in this repository as the source of truth. Do not assume that a service name or port from another machine's setup is identical.

## Security and operational notes

- Keep AWS credentials, `.env` files, API keys, and the PII HMAC salt out of Git.
- Use least-privilege IAM permissions; avoid broad administrator policies for routine pipeline execution.
- Treat the public Olist data as historical sample data, and treat synthetic CDC events as test traffic.
- Preserve S3 streaming checkpoints when resuming a live stream.
- Do not delete Docker volumes or S3 objects as part of a normal stop operation.
- This project is a learning/portfolio implementation and has not been assessed for production availability, disaster recovery, or regulatory compliance.

## Future improvements

- Register and query live Silver CDC output in Athena, then publish a repeatable live-data validation result.
- Add automated integration tests for Debezium, Kafka, Spark, S3, and Glue/Athena boundaries.
- Add CI checks for linting, unit tests, configuration validation, and reproducible documentation commands.
- Add infrastructure-as-code and least-privilege IAM policy examples after they are implemented and tested.
- Expand operational metrics for stream lag, event throughput, retry counts, and checkpoint recovery.

## Author

Muhammad Daniyal — [GitHub](https://github.com/mdaniyaldev2003-cpu)
