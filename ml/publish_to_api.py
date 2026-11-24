import os, requests
from datetime import datetime, timezone

def publish_predictions(records, model_version, input_data_cutoff=None):
    payload = {
        "model_name": "Indonesia_PM25_Forecaster",
        "model_version": model_version,
        "run_at": datetime.now(timezone.utc).isoformat(),
        "input_data_cutoff": input_data_cutoff,
        "notes": "Inference batch from notebook/model pipeline",
        "predictions": records,
    }
    response = requests.post(
        "http://127.0.0.1:8000/api/v1/ingest/predictions",
        json=payload,
        headers={"X-Ingest-Key": os.environ["UDARAKITA_INGEST_KEY"]},
        timeout=60,
    )
    response.raise_for_status()
    return response.json()

# records: list of dicts with city_code, horizon_hours, pm25, target_at.
