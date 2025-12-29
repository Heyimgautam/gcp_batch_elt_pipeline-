import yaml
import os
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.dummy import DummyOperator
from datetime import datetime
from scripts.extract import extract_crypto_data
from scripts.load import load_gcs_to_bigquery
from scripts.transform import run_bigquery_sql

CONFIG_DIR = "/home/airflow/gcs/dags/configs/"

def create_dag(config_path):
    with open(config_path) as f:
        config = yaml.safe_load(f)

    dag_cfg = config["dag"]
    project = config["project"]
    gcs = config["gcs"]
    bq = config["bigquery"]
    api = config["api"]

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
        tags=["gcp", "batch", "factory"]
    )

    with dag:
        start = DummyOperator(task_id="start")

        extract = PythonOperator(
            task_id="extract_to_gcs",
            python_callable=extract_crypto_data,
            op_kwargs={
                "api_config": api,
                "gcs_config": gcs,
                "execution_date": "{{ ds }}"
            }
        )

        load = load_gcs_to_bigquery(
            task_id="load_to_bigquery_raw",
            bucket=gcs["raw_bucket"],
            source_objects=["coins/date={{ ds }}/data.json"],
            destination_table=(
                f"{project['project_id']}."
                f"{bq['raw_dataset']}."
                f"{bq['raw_table']}"
            )
        )

        with open("/home/airflow/gcs/dags/sql/staging.sql") as f:
            staging_sql = f.read()

        with open("//home/airflow/gcs/dags/sql/analytics.sql") as f:
            analytics_sql = f.read()

        staging = run_bigquery_sql(
            task_id="staging_transform",
            sql=staging_sql
        )

        analytics = run_bigquery_sql(
            task_id="analytics_transform",
            sql=analytics_sql
        )

        end = DummyOperator(task_id="end")

        start >> extract >> load >> staging >> analytics >> end

    return dag

# -----------------------------
# AUTO-REGISTER DAGs
# -----------------------------
for file in os.listdir(CONFIG_DIR):
    if file.endswith(".yaml"):
        dag_path = os.path.join(CONFIG_DIR, file)
        dag_id = yaml.safe_load(open(dag_path))["dag"]["dag_id"]
        globals()[dag_id] = create_dag(dag_path)
