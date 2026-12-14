#!/usr/bin/env bash
set -euo pipefail

: "${AIRFLOW_ADMIN_PASSWORD:?Set AIRFLOW_ADMIN_PASSWORD in .env before starting Airflow}"

airflow db migrate
if ! airflow users list --output json | grep -q '"username": "admin"'; then
  airflow users create \
    --username admin \
    --firstname Local \
    --lastname Admin \
    --role Admin \
    --email admin@example.local \
    --password "$AIRFLOW_ADMIN_PASSWORD"
fi

airflow scheduler &
exec airflow webserver
