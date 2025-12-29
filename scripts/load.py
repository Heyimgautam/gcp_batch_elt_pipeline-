from airflow.providers.google.cloud.transfers.gcs_to_bigquery import GCSToBigQueryOperator

def load_gcs_to_bigquery(
    task_id,
    bucket,
    source_objects,
    destination_table
):
    return GCSToBigQueryOperator(
        task_id=task_id,
        bucket=bucket,
        source_objects=source_objects,
        destination_project_dataset_table=destination_table,
        source_format="NEWLINE_DELIMITED_JSON",
        autodetect=True,
        write_disposition="WRITE_APPEND"
    )
