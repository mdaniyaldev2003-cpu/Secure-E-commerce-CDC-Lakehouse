# Local runbook (Windows PowerShell)

## Safety

- Keep `.env` private. Do not commit passwords or AWS credentials.
- Keep Olist CSVs in `data/olist/`; this folder is Git-ignored.
- Never use `docker compose down -v` or volume-prune commands for this project unless intentionally deleting MySQL/Kafka data.
- The development PC has about 7.7 GB RAM. Run optional Spark and Airflow profiles separately, not together.

## First-time setup

```powershell
Copy-Item .env.example .env
# Set strong values in .env before starting
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
docker compose config --quiet
docker compose up -d --build mysql
```

## Load Olist baseline

```powershell
.\.venv\Scripts\python.exe .\src\ingestion\load_olist.py --tables customers sellers products product_category_translation orders order_items payments reviews --batch-size 500
.\.venv\Scripts\python.exe .\src\ingestion\load_geolocation.py --limit 5000 --batch-size 500
.\.venv\Scripts\python.exe .\src\ingestion\load_geolocation.py --batch-size 500
.\.venv\Scripts\python.exe .\src\quality\run_data_quality.py
```

The existing user's database is already initialized and populated; do not rerun initial setup blindly against another volume.

## CDC and baseline order

Start the base services (MySQL should already contain the Olist baseline):

```powershell
docker compose up -d mysql kafka debezium-connect
```

Apply the synthetic demo table migration to the existing MySQL volume:

```powershell
.\scripts\apply_cdc_demo_migration.ps1
```

Build the historical Delta baseline **before** registering the `no_data` CDC connector. This keeps the baseline step separate from subsequent change capture. Do not modify the Olist source tables while the baseline is being read; this learning setup does not implement a globally coordinated snapshot/offset hand-off.

```powershell
docker compose --profile lakehouse up -d --build spark
.\scripts\run_spark_snapshot.ps1
```

The snapshot script reads the nine MySQL tables via JDBC into Delta Bronze, cleans/deduplicates into Silver, then builds Gold `fact_order_items`, `fact_order_payments`, `dim_customers`, and `dim_products`.

Register (or update) the connector after the baseline completes. It reads credentials from `.env` and never writes them to the example JSON:

```powershell
.\scripts\register_debezium_connector.ps1
.\scripts\check_debezium_connector.ps1
```

The connector uses `snapshot.mode=no_data`: it captures table schemas but does not publish the already-loaded historical rows as READ events. It streams changes committed after the connector begins capture. Debezium documents `no_data` as a schema-only snapshot without READ events. Do not make Olist writes between the baseline extraction and connector start; for production-grade no-gap hand-off, use a coordinated snapshot/offset strategy.

## Validate live CDC events

Start the Kafka console consumer in terminal 1:

```powershell
.\scripts\read_cdc_events.ps1 -Topic ecommerce.ecommerce.cdc_demo_events -MaxMessages 3
```

In terminal 2 generate synthetic INSERT, UPDATE and DELETE events:

```powershell
.\scripts\create_cdc_demo_events.ps1
```

For the Delta stream, start `scripts/run_spark_kafka_bronze.ps1` in one terminal and `scripts/run_spark_silver.ps1` in another before generating the synthetic events. After Silver has processed them, stop both streams with Ctrl+C and run `scripts/materialize_cdc_demo_current_state.ps1`.

## Spark streaming

Keep the Spark service running:

```powershell
docker compose --profile lakehouse up -d --build spark
```

Run `scripts/run_spark_kafka_bronze.ps1` in terminal 1 and `scripts/run_spark_silver.ps1` in terminal 2. The Kafka Bronze reader uses `startingOffsets=latest`; start it before generating demo events to avoid missing the test records. The Spark Docker image installs Presidio and the Silver job masks only the configured synthetic PII fields via custom pattern recognizers. Local Python PII tests/CLI can be enabled with `pip install -r requirements-pii.txt`. Bronze contains raw CDC payloads and must be treated as a restricted zone. After the Silver stream has processed the demo events, stop the stream gracefully (Ctrl+C) and run `scripts/materialize_cdc_demo_current_state.ps1` to create a Gold current-state table for the synthetic demo records. This rebuild is scoped to the demo table.

## Airflow

Set a strong `AIRFLOW_ADMIN_PASSWORD` in `.env` before starting Airflow. The Compose file has a local-only fallback to keep the base stack's `docker compose config` valid, but do not use that fallback for a shared or exposed machine.

```powershell
docker compose --profile orchestration up -d --build airflow
```

Open `http://127.0.0.1:8080`, sign in with username `admin` and the password from `.env`. The Docker entrypoint explicitly creates this account. The `ecommerce_platform_health` DAG checks MySQL, Debezium connector/task state and Gold Delta output paths. It is a local resource-limited health/orchestration demonstration, not a production Airflow deployment.

## dbt + Athena

The `dbt/` project and models target Athena / AWS Glue after the curated tables have been published and registered in Glue. Install the optional adapter in a separate venv using `requirements-dbt.txt`, copy `dbt/profiles.yml.example` to `~/.dbt/profiles.yml`, configure the Athena staging S3 path and AWS profile, then run `dbt debug` and `dbt build` from the `dbt/` directory. dbt/Athena has not been run as part of the verified local setup.

## Stop / restart safely

```powershell
docker compose stop
docker compose start
```

To stop optional Spark/Airflow profiles too, run:

```powershell
docker compose --profile lakehouse --profile orchestration stop
```

This retains named volumes. Avoid `down -v`.
