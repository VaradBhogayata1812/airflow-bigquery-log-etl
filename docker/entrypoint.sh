#!/usr/bin/env bash
# Single-container Airflow for local demo: init DB, create admin from env, run scheduler + webserver.
set -euo pipefail

airflow db migrate

airflow users create \
  --username "${AIRFLOW_ADMIN_USER:-admin}" \
  --password "${AIRFLOW_ADMIN_PASSWORD:?Set AIRFLOW_ADMIN_PASSWORD in .env}" \
  --firstname Admin --lastname User --role Admin \
  --email "${AIRFLOW_ADMIN_EMAIL:-admin@example.com}" || true   # already exists on restart

airflow scheduler &
exec airflow webserver --port 8080
