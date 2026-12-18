# ShopStream Big Data Pipeline

![Python](https://img.shields.io/badge/python-3.11-blue)
![AWS](https://img.shields.io/badge/AWS-EMR%20%7C%20Lambda%20%7C%20RDS-orange)
![PySpark](https://img.shields.io/badge/PySpark-3.4-red)
![Build](https://github.com/Julian-Rincon/shopstream-bigdata/actions/workflows/ci.yml/badge.svg)

<p align="center"><a href="https://julian-rincon.github.io/#projects"><img src="https://julian-rincon.github.io/assets/videos/shopstream_poster.jpg" width="720" alt="▶ Watch the video (~1 min, narrated in Spanish, English captions)"></a><br><sub>▶ Watch the video (~1 min, narrated in Spanish, English captions)</sub></p>

ShopStream is an end-to-end AWS big data pipeline for a fictional e-commerce platform. It generates synthetic behavioral data, validates ingestion, computes analytics with Spark, stores warehouse tables in PostgreSQL, and exposes business metrics through a Flask API deployed with Zappa.

## Architecture

The pipeline starts with synthetic ShopStream event generation in Python. Five event types are created locally as partitioned CSV files: `page_view`, `click`, `search`, `product_view`, and `cart_event`. The files are uploaded to the raw S3 bucket under `events/year=YYYY/month=MM/day=DD/`.

Each new S3 object triggers the `shopstream-validator` Lambda. The Lambda reads the CSV from S3, infers the event type from the file name, validates common and event-specific rules, emits CloudWatch metrics, and quarantines invalid files with an error report. Valid raw data remains in the raw zone.

An EMR Spark job reads the raw S3 events, cleans and deduplicates records, imputes missing values, and writes curated Parquet datasets to the processed S3 bucket. The analytics layer includes top pages, bounce rate, conversion funnel, high-view low-cart products, navigation paths, device-country session time, and anomaly detection.

The RDS PostgreSQL warehouse stores dimensional and fact tables for downstream analytics. Glue Studio is documented as the managed ETL path for mapping processed Parquet outputs into the warehouse, applying data quality checks, scheduling daily jobs, and sending failure alerts through SNS.

The API layer is a Flask application deployed on AWS Lambda/API Gateway with Zappa. It reads RDS credentials from environment variables, uses a PostgreSQL connection pool, and exposes analytics endpoints for dashboards or portfolio demos.

## Components

- `data_generation/`: synthetic data generator and S3 upload script.
- `lambda_validator/`: S3-triggered Lambda validator with CloudWatch metrics and quarantine handling.
- `emr_analytics/`: PySpark EMR pipeline that produces analytics Parquet datasets.
- `glue_etl/`: RDS DWH schema and Glue Studio workflow documentation.
- `api/`: Flask API, Zappa configuration, and endpoint tests.
- `.github/workflows/ci.yml`: lint, test, and deploy pipeline for GitHub Actions.

## Local Setup

```bash
python -m pip install -r requirements.txt
python -m pip install -r api/requirements.txt
```

Create a local `.env` file with:

```text
AWS_REGION=us-east-1
S3_BUCKET_RAW=shopstream-raw-401466721010
S3_BUCKET_PROCESSED=shopstream-processed-401466721010
S3_BUCKET_SCRIPTS=shopstream-scripts-401466721010
RDS_HOST=<rds-endpoint>
RDS_PORT=5432
RDS_DB=shopstream_dwh
RDS_USER=shopstream_admin
RDS_PASSWORD=<password>
```

Run API tests:

```bash
pytest api/tests/ --cov=api --cov-report=term
```

Run the Flask API locally:

```bash
cd api
flask --app app run
```

## AWS Deployment

Generate and upload raw data:

```bash
python data_generation/generate_data.py
python data_generation/upload_to_s3.py
```

Deploy the Lambda validator by packaging `lambda_validator/validator` and uploading the deployment zip to the scripts bucket. Configure the S3 notification in `lambda_validator/s3_trigger.json`.

Run the EMR Spark pipeline:

```bash
aws emr create-cluster \
  --name "shopstream-pipeline" \
  --release-label emr-6.15.0 \
  --applications Name=Spark Name=Hadoop \
  --steps file://tmp_emr_steps.json \
  --auto-terminate \
  --region us-east-1
```

Create the RDS schema:

```bash
psql "host=$RDS_HOST port=5432 dbname=shopstream_dwh user=shopstream_admin" \
  -f glue_etl/rds_schema.sql
```

Deploy the API:

```bash
cd api
zappa deploy production
```

## Security Notes

This repository was built in an AWS Academy lab environment. For the class demo, PostgreSQL access on the RDS security group is restricted to the current public demo IP with a `/32` CIDR rule. The previous broad `0.0.0.0/0` PostgreSQL rule was removed.

In a production deployment, RDS should not be publicly reachable. The API Lambda should run inside private VPC subnets with security-group-to-security-group access to RDS, or connect through an approved private networking pattern such as VPC peering or a private endpoint. Public RDS access is not recommended for production workloads.

## API Endpoints

Health check:

```bash
curl "$API_URL/health"
```

Top pages by time on page:

```bash
curl "$API_URL/pages/top?metric=time_on_page&date=2025-06-01&limit=5"
```

Top page types by bounce rate:

```bash
curl "$API_URL/pages/top?metric=bounce_rate&date=2025-06-01&limit=5"
```

Session summary by country and device:

```bash
curl "$API_URL/sessions/summary?country=Colombia&device=mobile&date=2025-06-01"
```

Anomalies:

```bash
curl "$API_URL/anomalies?date=2025-06-01"
```

## How it's measured

Every figure cited for this project can be reproduced with one command.
Measured on 2026-11-16 (Python 3.14, latest releases of the dependencies in
`requirements.txt` / `api/requirements.txt`; CI uses Python 3.11).

| Metric | Value | Command (from the repo root) | Measured |
|---|---|---|---|
| Tests | 6 passed, 0 failed | `pytest api/tests/` | 2026-11-16 |
| Test coverage (as CI computes it) | 86 % (143 of 167 statements) | `pytest api/tests/ --cov=api --cov-report=term` | 2026-11-16 |
| Coverage of the application code only | 79 % (`api/app.py`, 89 of 113 statements) | same command, `api/app.py` row | 2026-11-16 |
| Coverage gate in CI | fails below 65 % | `--cov-fail-under=65` in `.github/workflows/` | 2026-11-16 |

**Criteria.**

- Tests are counted when they **pass**, not when they are collected.
- Coverage is line (statement) coverage from `pytest-cov`, measured over the
  `api` package. Blank lines and comments are not statements, so they are not
  counted. The 86 % headline is the `TOTAL` row, which also includes the test
  file itself (54 statements, 100 %); the 79 % row is the application code
  alone. Branch coverage is not measured.
- `glue_etl/`, `emr_analytics/`, `lambda_validator/` and `data_generation/`
  are outside the coverage scope: they need AWS services and are not
  covered by these tests.
- Setup: `pip install pytest pytest-cov -r requirements.txt -r api/requirements.txt`.
  On Python 3.14 the pinned `psycopg2-binary==2.9.9` does not build; use
  Python 3.11 (as CI does) or a newer `psycopg2-binary`.

## Tech Stack

- Python 3.11
- Pandas, NumPy, Faker
- AWS S3, Lambda, CloudWatch, EMR, Glue, RDS PostgreSQL, API Gateway
- PySpark
- Flask, psycopg2, Zappa
- GitHub Actions, pytest, flake8

---

<!-- julian-rincon-footer -->
<p align="center"><sub>Built by <b>Julián Rincón</b> · <a href="https://julian-rincon.github.io/#p-shopstream">Portfolio</a> · <a href="https://www.linkedin.com/in/julian-esteban-rinc%C3%B3n-rodriguez-1a05501b7/">LinkedIn</a> · <a href="https://github.com/Julian-Rincon">GitHub</a></sub></p>
