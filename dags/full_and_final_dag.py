import yaml
import os
import json
import requests
from datetime import datetime
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.dummy import DummyOperator
from airflow.providers.google.cloud.transfers.gcs_to_bigquery import GCSToBigQueryOperator
from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator
from google.cloud import storage


CONFIG_DIR = "/home/airflow/gcs/dags/configs/"
SQL_DIR = "/home/airflow/gcs/dags/sql/"



def extract_to_gcs(api_config, gcs_config, execution_date):
    response = requests.get(
        api_config["url"],
        params=api_config["params"],
        timeout=30
    )
    response.raise_for_status()
    data = response.json()

    # Convert list → newline delimited JSON
    ndjson = "\n".join(json.dumps(row) for row in data)

    client = storage.Client()
    bucket = client.bucket(gcs_config["raw_bucket"])

    file_path = f"coins/date={execution_date}/data.json"
    blob = bucket.blob(file_path)
    blob.upload_from_string(ndjson, content_type="application/json")


def create_dag_from_yaml(yaml_path):

    with open(yaml_path) as f:
        config = yaml.safe_load(f)

    dag_cfg = config["dag"]
    project_cfg = config["project"]
    gcs_cfg = config["gcs"]
    bq_cfg = config["bigquery"]
    api_cfg = config["api"]

    default_args = {
        "email": dag_cfg["email"],
        "email_on_failure": dag_cfg["email_on_failure"],
        "retries": 1
    }

    dag = DAG(
        dag_id=dag_cfg["dag_id"],
        start_date=datetime.fromisoformat(dag_cfg["start_date"]),
        schedule_interval=dag_cfg["schedule"],
        catchup=False,
        default_args=default_args,
        tags=["gcp", "batch", "yaml-driven"]
    )

    with dag:

   
        start = DummyOperator(task_id="start")

        extract = PythonOperator(
            task_id="extract_api_to_gcs",
            python_callable=extract_to_gcs,
            op_kwargs={
                "api_config": api_cfg,
                "gcs_config": gcs_cfg,
                "execution_date": "{{ ds }}"
            }
        )


        load = GCSToBigQueryOperator(
            task_id="load_gcs_to_bigquery_raw",
            bucket=gcs_cfg["raw_bucket"],
            source_objects=["coins/date={{ ds }}/data.json"],
            destination_project_dataset_table=(
                f"{project_cfg['project_id']}."
                f"{bq_cfg['raw_dataset']}."
                f"{bq_cfg['raw_table']}"
            ),
            source_format="NEWLINE_DELIMITED_JSON",
            autodetect=True,
            write_disposition="WRITE_APPEND"
        )


        with open(os.path.join(SQL_DIR, "staging.sql")) as f:
            staging_sql = f.read()

        staging = BigQueryInsertJobOperator(
            task_id="staging_transform",
            configuration={
                "query": {
                    "query": staging_sql,
                    "useLegacySql": False
                }
            }
        )

        with open(os.path.join(SQL_DIR, "analytics.sql")) as f:
            analytics_sql = f.read()

        analytics = BigQueryInsertJobOperator(
            task_id="analytics_transform",
            configuration={
                "query": {
                    "query": analytics_sql,
                    "useLegacySql": False
                }
            }
        )


        end = DummyOperator(task_id="end")

       
        start >> extract >> load >> staging >> analytics >> end

    return dag



for file in os.listdir(CONFIG_DIR):
    if file.endswith(".yaml"):
        yaml_file = os.path.join(CONFIG_DIR, file)
        dag_id = yaml.safe_load(open(yaml_file))["dag"]["dag_id"]
        globals()[dag_id] = create_dag_from_yaml(yaml_file)
