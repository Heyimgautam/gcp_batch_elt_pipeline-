from airflow.providers.google.cloud.operators.bigquery import BigQueryInsertJobOperator

def run_bigquery_sql(task_id, sql):
    return BigQueryInsertJobOperator(
        task_id=task_id,
        configuration={
            "query": {
                "query": sql,
                "useLegacySql": False
            }
        }
    )
