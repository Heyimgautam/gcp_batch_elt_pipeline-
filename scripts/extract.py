import requests
import json
from google.cloud import storage

def extract_crypto_data(api_config, gcs_config, execution_date):
    response = requests.get(
        api_config["url"],
        params=api_config["params"]
    )
    response.raise_for_status()

    data = response.json()

    file_path = f"coins/date={execution_date}/data.json"

    client = storage.Client()
    bucket = client.bucket(gcs_config["raw_bucket"])
    blob = bucket.blob(file_path)

    # Convert to newline-delimited JSON
    ndjson = "\n".join([json.dumps(row) for row in data])
    blob.upload_from_string(ndjson, content_type="application/json")
