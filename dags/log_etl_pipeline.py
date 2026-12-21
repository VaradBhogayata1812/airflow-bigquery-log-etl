"""Web server log ETL: GCS -> pandas -> BigQuery -> star schema -> Power BI.

One DAG with four stages that run in order:

    extract    download raw W3SVC1 *.log files from the raw GCS bucket
    transform  parse, clean, flag crawlers, geolocate IPs -> CSV in the transformed bucket
    load       load CSVs into a BigQuery staging table, then derive OS/browser/extension
    model      build dim_user / dim_time / dim_request / fact_requests (+ row-count check)

Configuration comes from environment variables (see .env.example). No secrets in code.
"""
from __future__ import annotations

import os
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.google.cloud.operators.bigquery import (
    BigQueryCreateEmptyDatasetOperator,
    BigQueryInsertJobOperator,
)
from airflow.providers.google.cloud.transfers.gcs_to_bigquery import GCSToBigQueryOperator
from airflow.utils.task_group import TaskGroup

PROJECT = os.environ.get("GCP_PROJECT_ID", "your-gcp-project")
DATASET = os.environ.get("BQ_DATASET", "weblogs")
LOCATION = os.environ.get("GCP_LOCATION", "europe-north1")
RAW_BUCKET = os.environ.get("RAW_BUCKET", "rawlogfiles")
RAW_PREFIX = os.environ.get("RAW_PREFIX", "W3SVC1/")
OUT_BUCKET = os.environ.get("TRANSFORMED_BUCKET", "transformedlogfiles")
OUT_PREFIX = "transformed_logs/"

WORK_DIR = Path(os.environ.get("ETL_WORK_DIR", "/opt/airflow/data"))
RAW_DIR, OUT_DIR = WORK_DIR / "raw", WORK_DIR / "transformed"

STAGING_SCHEMA = [
    {"name": n, "type": t, "mode": "NULLABLE"}
    for n, t in [
        ("date", "DATE"), ("time", "TIME"), ("s_ip", "STRING"), ("cs_method", "STRING"),
        ("cs_uri_stem", "STRING"), ("cs_uri_query", "STRING"), ("s_port", "INTEGER"),
        ("cs_username", "STRING"), ("c_ip", "STRING"), ("cs_user_agent", "STRING"),
        ("cs_cookie", "STRING"), ("cs_referer", "STRING"), ("sc_status", "INTEGER"),
        ("sc_substatus", "INTEGER"), ("sc_win32_status", "INTEGER"), ("sc_bytes", "INTEGER"),
        ("cs_bytes", "INTEGER"), ("time_taken", "INTEGER"), ("is_crawler", "BOOLEAN"),
        ("postal_code", "STRING"), ("geo_city", "STRING"), ("geo_state", "STRING"),
        ("geo_country", "STRING"),
    ]
]
SQL_PARAMS = {"project": PROJECT, "dataset": DATASET}


# --------------------------------------------------------------------- callables
def extract_from_gcs() -> int:
    from google.cloud import storage

    RAW_DIR.mkdir(parents=True, exist_ok=True)
    client = storage.Client()
    n = 0
    for blob in client.list_blobs(RAW_BUCKET, prefix=RAW_PREFIX):
        if blob.name.endswith(".log"):
            blob.download_to_filename(RAW_DIR / Path(blob.name).name)
            n += 1
    if n == 0:
        raise FileNotFoundError(f"No .log files under gs://{RAW_BUCKET}/{RAW_PREFIX}")
    return n


def transform_logs() -> int:
    import pandas as pd

    from etl.geo import add_geolocation
    from etl.parse import clean, flag_crawlers, read_log

    OUT_DIR.mkdir(parents=True, exist_ok=True)
    # Crawler detection runs across ALL files, so a bot seen fetching robots.txt
    # on one day is flagged on every day.
    df = pd.concat([clean(read_log(p)) for p in sorted(RAW_DIR.glob("*.log"))], ignore_index=True)
    df = add_geolocation(flag_crawlers(df))
    df[[f["name"] for f in STAGING_SCHEMA]].to_csv(OUT_DIR / "logs.csv", index=False)
    return len(df)


def upload_to_gcs() -> None:
    from google.cloud import storage

    bucket = storage.Client().bucket(OUT_BUCKET)
    for old in bucket.list_blobs(prefix=OUT_PREFIX):
        old.delete()
    for csv in OUT_DIR.glob("*.csv"):
        bucket.blob(OUT_PREFIX + csv.name).upload_from_filename(str(csv))


def bq_script(task_id: str, sql_file: str) -> BigQueryInsertJobOperator:
    return BigQueryInsertJobOperator(
        task_id=task_id,
        location=LOCATION,
        configuration={"query": {"query": "{% include '" + sql_file + "' %}", "useLegacySql": False}},
        params=SQL_PARAMS,
    )


# --------------------------------------------------------------------------- DAG
with DAG(
    dag_id="log_etl_pipeline",
    description="IIS web logs -> BigQuery star schema for Power BI",
    start_date=pendulum.datetime(2024, 1, 1, tz="UTC"),
    schedule="@daily",
    catchup=False,
    template_searchpath=[str(Path(__file__).parent / "sql")],
    default_args={"retries": 1, "retry_delay": timedelta(minutes=2)},
    tags=["etl", "bigquery", "gcs"],
) as dag:

    with TaskGroup("extract") as extract:
        PythonOperator(task_id="download_raw_logs", python_callable=extract_from_gcs)

    with TaskGroup("transform") as transform:
        PythonOperator(task_id="parse_clean_enrich", python_callable=transform_logs) >> PythonOperator(
            task_id="upload_transformed", python_callable=upload_to_gcs
        )

    with TaskGroup("load") as load:
        (
            BigQueryCreateEmptyDatasetOperator(
                task_id="ensure_dataset", project_id=PROJECT, dataset_id=DATASET,
                location=LOCATION, if_exists="ignore",
            )
            >> GCSToBigQueryOperator(
                task_id="gcs_to_staging",
                bucket=OUT_BUCKET,
                source_objects=[OUT_PREFIX + "*.csv"],
                destination_project_dataset_table=f"{PROJECT}.{DATASET}.staging",
                schema_fields=STAGING_SCHEMA,
                skip_leading_rows=1,
                write_disposition="WRITE_TRUNCATE",  # idempotent re-runs: no duplicate rows
                location=LOCATION,
            )
            >> bq_script("derive_fields", "processed.sql")
        )

    with TaskGroup("model") as model:
        bq_script("build_star_schema", "star_schema.sql")

    extract >> transform >> load >> model
