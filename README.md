# Airflow → BigQuery Web-Log ETL

An end-to-end data pipeline that takes **raw IIS web-server logs**, cleans and enriches them, loads them into **BigQuery** as a **star schema**, and serves them to a **Power BI** dashboard. The pipeline is orchestrated with **Apache Airflow** on **Google Cloud Platform**.

![Airflow](https://img.shields.io/badge/Apache%20Airflow-017CEE?logo=apacheairflow&logoColor=white)
![BigQuery](https://img.shields.io/badge/BigQuery-669DF6?logo=googlebigquery&logoColor=white)
![GCS](https://img.shields.io/badge/Cloud%20Storage-4285F4?logo=googlecloud&logoColor=white)
![Python](https://img.shields.io/badge/Python-3776AB?logo=python&logoColor=white)
![Power BI](https://img.shields.io/badge/Power%20BI-F2C811?logo=powerbi&logoColor=black)
![Docker](https://img.shields.io/badge/Docker-2496ED?logo=docker&logoColor=white)

---

## Architecture

```mermaid
flowchart LR
    A[(GCS<br/>raw W3SVC1 logs)] -->|extract| B[Parse & clean<br/>pandas]
    B --> C[Crawler detection<br/>+ IP geolocation]
    C -->|CSV| D[(GCS<br/>transformed)]
    D -->|load| E[(BigQuery<br/>staging)]
    E -->|SQL| F[(processed<br/>OS · browser · bytes)]
    F -->|model| G[(Star schema<br/>fact + 3 dims)]
    G --> H[Power BI<br/>dashboard]
```

One Airflow DAG, `log_etl_pipeline`, runs four task groups in order:

| Stage | What happens |
|---|---|
| **extract** | Downloads every `*.log` from the raw GCS bucket |
| **transform** | Handles both IIS log layouts (14 and 18 fields, tab- or space-separated), converts `-` to NULL, fixes types, flags crawlers (any IP that requested `/robots.txt`), and geolocates each unique IP once via ipinfo.io |
| **load** | Loads the CSV into a BigQuery staging table (idempotent `WRITE_TRUNCATE`), then derives total bytes, OS, browser and file extension in SQL |
| **model** | Builds `dim_user`, `dim_time`, `dim_request` and `fact_requests`, then checks that the fact table has **exactly** one row per request |

### Star schema

```mermaid
erDiagram
    fact_requests }o--|| dim_user : user_key
    fact_requests }o--|| dim_time : time_key
    fact_requests }o--|| dim_request : request_key
    fact_requests { int user_key int time_key int request_key string cs_method int time_taken int total_bytes }
    dim_user { int user_key string c_ip bool is_crawler string os string browser string geo_country string geo_city }
    dim_time { int time_key date date int hour int week_of_year string month_name int quarter int year }
    dim_request { int request_key string s_ip int sc_status string extension }
```

## The data

The dataset is **151,919 requests** from **4,006 unique visitors** in **105 countries**, logged on 92 days between Oct 2009 and May 2011 (about 1 GB transferred).

| Finding | Value |
|---|---|
| Crawler traffic (IPs that fetched `robots.txt`) | **36%** of requests |
| Successful (200) / Not modified (304) / Not found (404) | 79% / 11% / 10% |
| Top countries | US 36%, GB 20%, RU 7% |
| Most-served content | `.aspx` pages, then `.jpeg` images |

![Requests per month](docs/requests_per_month.png)
![Breakdowns](docs/breakdowns.png)

<!-- Add a screenshot of the Power BI report here: docs/powerbi_dashboard.png -->

## Engineering notes

**A fan-out bug in the first version.** The original Power BI model's fact table had **31.6 million rows for 151,919 log lines**, 208 times too many. The cause was a join on keys that weren't unique: rows in the first 1,000 differ only in `time_key`, so each request matched many time rows and visit/request totals were inflated. In this version:

- each dimension is `DISTINCT` on exactly the columns used to join back to it, and
- the `model` stage fails the run if `COUNT(fact_requests) ≠ COUNT(processed)`.

**Other fixes made while refactoring:**

- Three separately scheduled DAGs (extract, transform and load), with nothing ensuring they ran in order, became **one DAG with explicit dependencies**.
- Staging loads used `WRITE_APPEND`, so a re-run duplicated data. They now use `WRITE_TRUNCATE`, so re-runs are safe.
- Crawler detection used to run per file, so a bot was only flagged on the day it fetched `robots.txt`. It now runs across all files.
- Geolocation was called once per row. It is now called once per unique IP (about 38× fewer API calls), and a failed lookup no longer fails the task.
- File extension parsing returned the whole path for URLs without a dot (such as `/`). It now uses a regex and returns `(none)` for those.
- The API token, admin password and GCP project ID were hard-coded. They now come from environment variables.

## Project structure

```
dags/
├── log_etl_pipeline.py   # the Airflow DAG
├── etl/
│   ├── parse.py          # log reading, cleaning, crawler flag (pure pandas, unit-tested)
│   └── geo.py            # ipinfo.io enrichment, one lookup per IP
└── sql/
    ├── processed.sql     # derived fields: total bytes, OS, browser, extension
    └── star_schema.sql   # dimensions + fact + row-count quality gate
docker/                   # Airflow image + entrypoint
sample_logs/              # small anonymised sample, one file per log layout
tests/                    # offline tests with sample IIS logs
```

## Run it

```bash
# 1. Tests (no cloud needed)
pip install -r requirements-dev.txt
pytest

# 2. Airflow locally
cp .env.example .env                       # fill in project, buckets, token, admin password
mkdir keys && cp ~/path/to/sa-key.json keys/service-account.json
docker build -f docker/Dockerfile -t log-etl .
docker run --env-file .env -p 8080:8080 \
  -v "$PWD/keys:/opt/airflow/keys:ro" log-etl
# open http://localhost:8080 and trigger `log_etl_pipeline`
```

To try the pipeline without your own logs, upload the two files in `sample_logs/`: 300 anonymised requests, one file per IIS layout. Client IPs are replaced with documentation addresses, and cookies, usernames, query strings and referrers are removed. The full raw logs are not published because they contain visitor data.

Upload your raw `*.log` files to `gs://$RAW_BUCKET/$RAW_PREFIX`, then connect Power BI to the BigQuery dataset and use `fact_requests` with its three dimensions.

## License

MIT, © Varad Bhogayata
