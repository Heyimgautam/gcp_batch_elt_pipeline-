# GCP End-to-End Batch Data Pipeline (YAML-Driven DAG Factory)

This project demonstrates a **production-grade GCP batch data engineering pipeline** built using **Apache Airflow DAG Factory pattern**, where **each YAML configuration dynamically generates a new DAG**.

The pipeline follows a strict **Extract → Load → Transform (ELT)** architecture and is fully **Cloud Composer compatible**.

---
## Project Snapshots
please view docs folder in this repo

## Key Highlights

- YAML-driven **DAG generator (DAG Factory pattern)**
- Modular ETL design (Extract, Load, Transform separated)
- Google Cloud native services (GCS, BigQuery)
- Apache Airflow orchestration
- Failure alert emails configured via YAML
- Dummy operators for clean pipeline boundaries
- Partitioned analytics tables for cost optimization

---

##  Architecture Overview

**High-level Flow**

Public API
↓
Extract (Python)
↓
Google Cloud Storage (Raw Zone)
↓
Load (GCS → BigQuery Raw Tables)
↓
Transform (BigQuery SQL)
↓
Analytics Tables


---

## Architecture Diagram

configs/*.yaml
│
▼
DAG Factory (dag_factory.py)
│
▼
Apache Airflow
┌───────────────┐
│ Dummy Start │
└──────┬────────┘
▼
┌────────────────────┐
│ Extract (API → GCS)│
└──────┬─────────────┘
▼
┌─────────────────────────────┐
│ Load (GCS → BigQuery Raw) │
└──────┬──────────────────────┘
▼
┌─────────────────────────────┐
│ Transform (Staging Tables) │
└──────┬──────────────────────┘
▼
┌─────────────────────────────┐
│ Transform (Analytics Tables)│
└──────┬──────────────────────┘
▼
┌───────────────┐
│ Dummy End │
└───────────────┘


---

##  DAG Factory Pattern (Core Design)

- The DAG factory scans the `configs/` directory
- Each YAML file represents **one independent pipeline**
- Adding a new pipeline requires **no DAG code changes**
- Airflow auto-registers DAGs dynamically

**One YAML file = One DAG**

---

## Project Structure

gcp-batch-etl/
│
├── dags/
│ └── dag_factory.py
│
├── configs/
│ ├── crypto_pipeline.yaml
│
├── scripts/
│ ├── extract.py
│ ├── load.py
│ └── transform.py
│
├── sql/
│ ├── staging.sql
│ └── analytics.sql
│
├── requirements.txt
└── README.md

## Author

I built as a **Data Engineering portfolio project** showcasing real-world GCP and Airflow practices.

## Technologies Used

- **Python 3**
- **Apache Airflow**
- **Google Cloud Storage (GCS)**
- **BigQuery**
- **Docker**
- **YAML Configuration**
- **SQL (BigQuery)**

---

##  Pipeline Steps Explained

### Extract
- Fetches data from a public REST API
- Converts data into newline-delimited JSON
- Stores raw data in GCS (immutable raw zone)

### Load
- Loads raw JSON data from GCS into BigQuery raw tables
- Uses schema autodetection
- Append-only design for auditability

### Transform
- SQL-based transformations in BigQuery
- Raw → Staging → Analytics layers
- Partitioned tables for performance & cost efficiency

### Orchestration
- Fully automated via Apache Airflow
- Configurable scheduling via YAML
- Email alerts on failures

---

## Failure Alerting

- Email alerts configured directly in YAML
- Alerts triggered automatically on DAG failure
- Supports multiple recipients

---

## Data Modeling Strategy

- **Raw Layer**: JSON ingestion tables
- **Staging Layer**: Cleaned, structured tables
- **Analytics Layer**: Aggregated, partitioned fact tables

---

## Highlights

- Implemented scalable DAG Factory pattern in Airflow
- Built end-to-end batch data pipeline on GCP
- Used GCS as raw data lake and BigQuery as data warehouse
- Automated pipelines with failure alerting
- Designed cost-optimized BigQuery tables

