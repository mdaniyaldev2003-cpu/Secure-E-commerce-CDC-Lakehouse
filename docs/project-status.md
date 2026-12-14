# Project status

Last verified user-side milestone: 2026-12-14. Update this file after repeating each step on the local machine.

## Implemented and verified on the user's machine

- [x] Olist dataset extracted locally; CSV files are excluded from Git.
- [x] Nine MySQL source tables created and populated.
- [x] Eight non-geolocation CSVs loaded through a Python batch loader.
- [x] Geolocation source CSV processed in batches: 1,000,163 rows read; final table count 738,332.
- [x] Geolocation exact-row SHA-256 hash unique index; duplicate re-run test inserted zero new rows.
- [x] Geolocation stored rows had zero nulls in ZIP, latitude, longitude, city, and state at validation time.
- [x] MySQL ROW binlogging, FULL row image and metadata verified.
- [x] Dedicated Debezium user created and required privileges verified.
- [x] Kafka 4.1.2 container started.
- [x] Debezium Connect 3.5.2.Final container started.
- [x] MySQL connector plugin listed by the Kafka Connect REST API.

## Included as implementation files; runtime verification still required

- [ ] Apply the `cdc_demo_events` migration to the existing MySQL volume.
- [ ] Register the MySQL connector using the supplied PowerShell script.
- [ ] Verify INSERT, UPDATE, DELETE messages in Kafka.
- [ ] Build and run the optional Spark image.
- [ ] Run MySQL-to-Delta baseline snapshot, Silver cleaning, and Gold models.
- [ ] Run Kafka-to-Bronze and Bronze-to-Silver streams; verify Presidio masking.
- [ ] Build and run optional Airflow profile and turn on the health DAG.
- [ ] Rebuild the synthetic CDC demo current-state Gold table from masked Silver events.
- [ ] Configure AWS S3 / Glue / Athena and run dbt models.
- [ ] Add screenshots / demo recording after runtime verification.

Do not describe all stages as completed until the pending checklist has been executed successfully. The current user-side proof covers the MySQL ingestion and Kafka/Debezium infrastructure only.
