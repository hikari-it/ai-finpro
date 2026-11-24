"""Inference service UdaraKita: mirrors preprocessing notebook feature engineering."""
from __future__ import annotations

import json
import logging
from datetime import datetime, timedelta, timezone
from pathlib import Path

import joblib
import numpy as np
import pandas as pd
from sqlalchemy import text
from sqlalchemy.orm import Session

logger = logging.getLogger("udarakita.prediction")
MODEL_DIR = Path(__file__).resolve().parent / "models"
METADATA_PATH = MODEL_DIR / "metadata.json"
HORIZONS = (6, 12, 24)
REQUIRED_HISTORY = 25  # latest row + 24 historical hourly rows


def _load_bundle():
    if not METADATA_PATH.is_file():
        raise FileNotFoundError(f"Metadata model tidak ditemukan: {METADATA_PATH}")
    metadata = json.loads(METADATA_PATH.read_text(encoding="utf-8"))
    models = {}
    for horizon in HORIZONS:
        info = metadata[str(horizon)]
        path = MODEL_DIR / info["model_file"]
        if not path.is_file():
            raise FileNotFoundError(f"Model {horizon} jam tidak ditemukan: {path}")
        model = joblib.load(path)
        features = info["features"]
        n_features = getattr(model, "n_features_in_", None)
        if n_features is not None and n_features != len(features):
            raise ValueError(
                f"Jumlah fitur model {horizon}h ({n_features}) tidak cocok "
                f"dengan metadata ({len(features)})."
            )
        models[horizon] = {"model": model, "features": features, "configuration": info.get("configuration")}
    return metadata, models


# Loaded once per process; model artifacts must be trusted files created by this project.
_METADATA, _MODELS = _load_bundle()


def _city_frame(db: Session, city: dict) -> pd.DataFrame:
    rows = db.execute(text("""
        SELECT o.observed_at, o.pm25,
               w.temperature_c, w.relative_humidity, w.wind_speed_ms,
               w.wind_direction_deg, w.precipitation_mm, w.pressure_hpa,
               w.boundary_layer_height_m
        FROM air_quality_observations o
        JOIN weather_observations w
          ON w.city_id = o.city_id AND w.observed_at = o.observed_at
        WHERE o.city_id = :city_id AND o.pm25 IS NOT NULL
        ORDER BY o.observed_at DESC
        LIMIT :limit
    """), {"city_id": city["id"], "limit": REQUIRED_HISTORY}).mappings().all()
    if len(rows) < REQUIRED_HISTORY:
        raise ValueError(f"{city['name']}: hanya {len(rows)} jam data gabungan; perlu {REQUIRED_HISTORY} jam.")

    frame = pd.DataFrame([dict(r) for r in rows]).sort_values("observed_at").reset_index(drop=True)
    frame["observed_at"] = pd.to_datetime(frame["observed_at"], utc=True)
    gaps = frame["observed_at"].diff().dropna()
    if not (gaps == pd.Timedelta(hours=1)).all():
        raise ValueError(f"{city['name']}: riwayat data tidak berurutan per jam; prediksi dilewati.")
    if frame["pm25"].isna().any():
        raise ValueError(f"{city['name']}: terdapat PM2.5 kosong dalam 25 jam terakhir.")
    return frame


def _make_features(frame: pd.DataFrame, city_name: str) -> dict:
    """Build the same lag/rolling/calendar features as 02_udarakita_preprocessing_ml.ipynb."""
    d = frame.copy()
    d["hour"] = d.observed_at.dt.hour
    d["day_of_week"] = d.observed_at.dt.dayofweek
    d["day_of_month"] = d.observed_at.dt.day
    d["month"] = d.observed_at.dt.month

    pm = d["pm25"]
    for lag in (1, 3, 6, 12, 24):
        d[f"pm25_lag_{lag}h"] = pm.shift(lag)
    for window in (3, 6, 12, 24):
        d[f"pm25_rolling_mean_{window}h"] = pm.shift(1).rolling(window, min_periods=window).mean()
    d["pm25_rolling_std_6h"] = pm.shift(1).rolling(6, min_periods=6).std()

    latest = d.iloc[-1].to_dict()
    latest["pm25"] = float(latest["pm25"])
    # Notebook city dummies use the exact cities.name values, e.g. city_Jakarta.
    for name in ("Pekanbaru", "Pontianak", "Palangkaraya", "Jakarta", "Bandung",
                 "Semarang", "Malang", "Denpasar", "Makassar", "Jayapura"):
        latest[f"city_{name}"] = int(city_name == name)
    return latest


def run_predictions(db: Session) -> dict:
    """Generate 6h/12h/24h forecasts for every active city and persist one atomic run."""
    cities = db.execute(text("SELECT id, code, name FROM cities WHERE is_active ORDER BY name")).mappings().all()
    if not cities:
        raise RuntimeError("Tidak ada kota aktif di database.")

    generated_at = datetime.now(timezone.utc)
    prepared = []
    skipped = []
    cutoffs = []
    for city_row in cities:
        city = dict(city_row)
        try:
            frame = _city_frame(db, city)
            feature_row = _make_features(frame, city["name"])
            latest_time = frame.iloc[-1]["observed_at"].to_pydatetime()
            cutoffs.append(latest_time)
            prepared.append((city, feature_row, latest_time))
        except Exception as exc:
            logger.warning("Prediksi dilewati untuk %s: %s", city["code"], exc)
            skipped.append({"city_code": city["code"], "reason": str(exc)})

    if not prepared:
        raise RuntimeError("Tidak ada kota yang memiliki data lengkap untuk prediksi.")

    feature_set = {
        str(h): {"features": _MODELS[h]["features"], "configuration": _MODELS[h]["configuration"]}
        for h in HORIZONS
    }
    model_id = db.execute(text("""
        INSERT INTO model_versions(model_name, version, framework, artifact_uri, feature_set, is_active)
        VALUES(:name, :version, :framework, :artifact, CAST(:features AS jsonb), TRUE)
        ON CONFLICT(model_name, version) DO UPDATE SET
          framework=EXCLUDED.framework, artifact_uri=EXCLUDED.artifact_uri,
          feature_set=EXCLUDED.feature_set, is_active=TRUE
        RETURNING id
    """), {
        "name": "UdaraKita Random Forest Bundle",
        "version": "2026-11-tuned-v1",
        "framework": f"scikit-learn {__import__('sklearn').__version__}",
        "artifact": str(MODEL_DIR),
        "features": json.dumps(feature_set),
    }).scalar_one()

    cutoff = min(cutoffs)
    run_id = db.execute(text("""
        INSERT INTO prediction_runs(model_version_id, run_at, input_data_cutoff, status, notes)
        VALUES(:model_id, :run_at, :cutoff, 'completed', :notes)
        RETURNING id
    """), {
        "model_id": model_id,
        "run_at": generated_at,
        "cutoff": cutoff,
        "notes": "Model 6h baseline PM2.5+Weather; model 12h dan 24h hasil hyperparameter tuning. Fitur dibangun sesuai notebook preprocessing.",
    }).scalar_one()

    saved = 0
    for city, features, latest_time in prepared:
        for horizon in HORIZONS:
            info = _MODELS[horizon]
            X = pd.DataFrame([[features.get(col, 0) for col in info["features"]]], columns=info["features"])
            prediction = max(0.0, float(info["model"].predict(X)[0]))
            target_at = latest_time + timedelta(hours=horizon)
            explanation = {
                "model_configuration": info["configuration"],
                "input_observed_at": latest_time.isoformat(),
                "data_source_note": "PM2.5 berasal dari Open-Meteo Air Quality/CAMS modeled estimate, bukan pengukuran stasiun ground-truth.",
            }
            db.execute(text("""
                INSERT INTO predictions(run_id, city_id, generated_at, target_at, horizon_hours,
                    pm25_predicted, predicted_ispu, predicted_category, explanation)
                VALUES(:run_id, :city_id, :generated_at, :target_at, :horizon,
                    :pm25, :ispu, :category, CAST(:explanation AS jsonb))
            """), {
                "run_id": run_id, "city_id": city["id"], "generated_at": generated_at,
                "target_at": target_at, "horizon": horizon, "pm25": prediction,
                "ispu": _ispu(prediction), "category": _category(prediction),
                "explanation": json.dumps(explanation),
            })
            saved += 1

    db.commit()
    return {
        "status": "completed", "run_id": str(run_id), "generated_at": generated_at.isoformat(),
        "cities_predicted": len(prepared), "prediction_records": saved,
        "horizons": list(HORIZONS), "skipped_cities": skipped,
    }


def _category(value: float) -> str:
    if value <= 15.5: return "Baik"
    if value <= 55.4: return "Sedang"
    if value <= 150.4: return "Tidak Sehat"
    if value <= 250.4: return "Sangat Tidak Sehat"
    return "Berbahaya"


def _ispu(value: float) -> int:
    bands = [(0, 15.5, 0, 50), (15.5, 55.4, 50, 100), (55.4, 150.4, 100, 200),
             (150.4, 250.4, 200, 300), (250.4, 500, 300, 500)]
    for low, high, out_low, out_high in bands:
        if value <= high:
            return round(out_low + (out_high - out_low) * (value - low) / (high - low))
    return 500
