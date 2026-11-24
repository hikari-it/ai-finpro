"""
Publish the v4 notebook's outputs/forecast.json to the local UdaraKita API.

Run from the udarakita_integration folder:
    python ml/publish_forecast_json.py ml/forecast.json

The script reads INGEST_API_KEY from backend/.env (no secret in notebook).
It stores CAMS/Open-Meteo model estimates with explicit provenance; these are
not ground-station measurements.
"""
from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

from urllib.request import Request, urlopen
from urllib.error import HTTPError, URLError
from dotenv import load_dotenv
import os

ROOT = Path(__file__).resolve().parents[1]
BACKEND_ENV = ROOT / "backend" / ".env"
load_dotenv(BACKEND_ENV)

API_BASE = os.getenv("UDARAKITA_API_BASE", "http://127.0.0.1:8000/api/v1").rstrip("/")
INGEST_KEY = os.getenv("INGEST_API_KEY") or os.getenv("UDARAKITA_INGEST_KEY")
TZ = ZoneInfo("Asia/Jakarta")
SOURCE_CODE = "open_meteo_air"


def parse_local_datetime(value: str) -> datetime:
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=TZ)
    return dt


def build_batches(payload: dict) -> tuple[dict, dict]:
    generated = parse_local_datetime(payload["generated_at_wib"])
    basis = str(payload.get("forecast_basis", ""))
    is_24h_basis = "24 jam" in basis.lower()
    run_id = str(payload.get("run_id", generated.strftime("%Y%m%d_%H%M")))
    observations = []
    predictions = []

    for city in payload.get("cities", []):
        city_name = str(city["city"]).strip()
        city_code = city_name.lower().replace(" ", "_")
        now = city.get("now") or {}
        current_value = now.get("pm25_24h_mean") if is_24h_basis else now.get("pm25")
        if current_value is None:
            current_value = now.get("pm25")
        if current_value is not None:
            observations.append({
                "city_code": city_code,
                "observed_at": generated.isoformat(),
                "pm25": max(0.0, float(current_value)),
                "source_code": SOURCE_CODE,
                "raw_payload": {
                    "provider": "Open-Meteo Air Quality / CAMS",
                    "provenance": "model_estimate_not_ground_station_observation",
                    "forecast_basis": basis,
                    "pm25_instantaneous": now.get("pm25"),
                    "pm25_24h_mean": now.get("pm25_24h_mean"),
                    "run_id": run_id,
                    "calibrated_with_stations": payload.get("calibrated_with_stations", []),
                },
            })

        for fc in city.get("forecast", []):
            horizon = int(fc["horizon_h"])
            value = fc.get("pm25_24h_mean_est") if is_24h_basis else fc.get("pm25")
            if value is None:
                value = fc.get("pm25")
            if value is None:
                continue
            target_at = generated + timedelta(hours=horizon)
            item = {
                "city_code": city_code,
                "horizon_hours": horizon,
                "pm25": max(0.0, float(value)),
                "target_at": target_at.isoformat(),
                "explanation": {
                    "provider": "Open-Meteo Air Quality / CAMS + v4 ensemble",
                    "provenance": "model_forecast_not_ground_truth",
                    "forecast_basis": basis,
                    "pm25_raw_forecast": fc.get("pm25"),
                    "pm25_24h_mean_est": fc.get("pm25_24h_mean_est"),
                    "category_from_notebook": fc.get("category"),
                    "ispu_from_notebook": fc.get("ispu"),
                    "early_warning": city.get("early_warning"),
                    "data_quality": city.get("data_quality"),
                    "drivers_24h": city.get("drivers_24h", []),
                    "run_id": run_id,
                },
            }
            # Bounds are directly comparable only when the model target is 24-hour PM2.5.
            if is_24h_basis:
                if fc.get("pm25_low") is not None:
                    item["lower_bound"] = max(0.0, float(fc["pm25_low"]))
                if fc.get("pm25_high") is not None:
                    item["upper_bound"] = max(0.0, float(fc["pm25_high"]))
            predictions.append(item)

    observation_batch = {"observations": observations}
    prediction_batch = {
        "model_name": "Indonesia_PM25_Forecaster_v4",
        "model_version": f"v4-{run_id}",
        "run_at": generated.isoformat(),
        "input_data_cutoff": generated.isoformat(),
        "notes": (
            "v4 notebook ensemble. PM2.5 source is Open-Meteo Air Quality/CAMS "
            "(model product), not ground-station measurement. "
            f"Forecast basis: {basis}."
        ),
        "predictions": predictions,
    }
    return observation_batch, prediction_batch


def request_json(method: str, endpoint: str, body: dict | None = None) -> dict:
    data = json.dumps(body).encode("utf-8") if body is not None else None
    headers = {"Accept": "application/json"}
    if body is not None:
        headers["Content-Type"] = "application/json"
    if INGEST_KEY:
        headers["X-Ingest-Key"] = INGEST_KEY
    req = Request(f"{API_BASE}{endpoint}", data=data, headers=headers, method=method)
    try:
        with urlopen(req, timeout=90) as response:
            return json.loads(response.read().decode("utf-8"))
    except HTTPError as exc:
        detail = exc.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"{method} {endpoint} gagal ({exc.code}): {detail[:1500]}") from exc


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("forecast_json", nargs="?", default=str(ROOT / "ml" / "forecast.json"))
    parser.add_argument("--dry-run", action="store_true", help="Validasi dan hitung jumlah record tanpa mengirim ke API")
    args = parser.parse_args()

    path = Path(args.forecast_json).expanduser()
    if not path.is_absolute():
        path = (Path.cwd() / path).resolve()
    if not path.exists():
        print(f"File tidak ditemukan: {path}")
        print("Unduh outputs/forecast.json dari Google Drive, lalu simpan sebagai ml/forecast.json.")
        return 2

    with path.open("r", encoding="utf-8") as f:
        payload = json.load(f)
    observation_batch, prediction_batch = build_batches(payload)

    print(f"Forecast file : {path}")
    print(f"Run ID        : {payload.get('run_id')}")
    print(f"Observations  : {len(observation_batch['observations'])}")
    print(f"Predictions   : {len(prediction_batch['predictions'])}")
    print("Provenance    : Open-Meteo Air Quality/CAMS model estimate (not station ground truth)")

    if args.dry_run:
        print("DRY RUN: tidak ada data yang dikirim.")
        return 0
    if not INGEST_KEY:
        print(f"INGEST_API_KEY tidak ditemukan. Pastikan ada di {BACKEND_ENV}")
        return 2

    # Check API/database before writing anything.
    health = request_json("GET", "/health/db")
    print("Database      :", health)

    if observation_batch["observations"]:
        print("Observation result:", request_json("POST", "/ingest/observations", observation_batch))
    if prediction_batch["predictions"]:
        print("Prediction result :", request_json("POST", "/ingest/predictions", prediction_batch))
    print("Selesai. Buka /api/v1/dashboard/cities untuk memeriksa data dashboard.")
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except (URLError, TimeoutError) as exc:
        print(f"Koneksi API gagal: {exc}")
        raise SystemExit(1)
    except Exception as exc:
        print(f"Publish gagal: {exc}")
        raise SystemExit(1)
