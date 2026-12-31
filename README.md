# E-commerce Batch ETL (PySpark, Airflow, PostgreSQL)

**Stack:** Python · PySpark · Apache Airflow · PostgreSQL · Docker Compose · Pytest

Batch pipeline that validates order records, builds a star schema with PySpark, loads PostgreSQL with idempotent upserts and runs data-quality gates, orchestrated by Airflow.

```mermaid
flowchart LR
  A[Raw CSV] --> B[PySpark: cast, validate, deduplicate]
  B --> C[(Parquet facts and dimensions)]
  B --> D[Daily aggregates]
  C --> E[(PostgreSQL warehouse)]
  D --> E
  E --> F[Quality checks]
```

## Measured on the 1,000,000-row dataset (December 2026)

| Result | Value |
|---|---|
| Fact rows loaded | 1,000,000 |
| Products / sellers | 89,999 / 9,000 |
| Daily aggregate rows | 731 |
| Second load | Same row counts (idempotent) |
| Quality checks | 5 of 5 passed |

The PySpark job and the PostgreSQL 16 load were run directly. The Airflow scheduler and Docker Compose stack were not part of this run. The source dataset is not redistributed.

## Run
```bash
python scripts/make_sample_data.py   # synthetic sample, same schema
cp .env.example .env                 # change the default passwords
docker compose up airflow-init && docker compose up -d
```
Open `http://localhost:8080` and trigger `ecommerce_batch_etl`. For local development only.

## Tests
```bash
pip install -r requirements-test.txt
python -m pytest -q tests
```
