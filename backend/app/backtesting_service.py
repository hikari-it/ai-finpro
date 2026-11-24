"""Walk-forward backtesting UdaraKita menggunakan observasi historis.

Memakai bundle model dan feature engineering yang sama dengan prediction_service.py.
Hasil disimpan terpisah dari tabel predictions/prediction_evaluations.
"""
from __future__ import annotations

import logging
from datetime import datetime, timezone

import numpy as np
import pandas as pd
from sqlalchemy import text
from sqlalchemy.orm import Session

from .prediction_service import _MODELS, _make_features, HORIZONS

logger = logging.getLogger("udarakita.backtesting")
MIN_HISTORY = 25


def _load_city_history(db: Session, city: dict) -> pd.DataFrame:
    # Ambil observasi PM2.5 + cuaca yang timestamp-nya sama.
    # Jika satu timestamp punya lebih dari satu source, hentikan kota tersebut
    # agar tidak terjadi join silang/duplikasi data secara diam-diam.
    duplicate = db.execute(text("""
        SELECT COUNT(*) FROM (
            SELECT o.observed_at
            FROM air_quality_observations o
            JOIN weather_observations w
              ON w.city_id = o.city_id AND w.observed_at = o.observed_at
            WHERE o.city_id = :city_id AND o.pm25 IS NOT NULL
            GROUP BY o.observed_at
            HAVING COUNT(*) > 1
        ) q
    """), {"city_id": city["id"]}).scalar_one()

    if duplicate:
        raise ValueError(
            f"{city['name']}: ditemukan {duplicate} timestamp dengan lebih dari "
            "satu pasangan observasi; periksa duplikasi source_id."
        )

    rows = db.execute(text("""
        SELECT o.observed_at, o.pm25,
               w.temperature_c, w.relative_humidity, w.wind_speed_ms,
               w.wind_direction_deg, w.precipitation_mm, w.pressure_hpa,
               w.boundary_layer_height_m
        FROM air_quality_observations o
        JOIN weather_observations w
          ON w.city_id = o.city_id AND w.observed_at = o.observed_at
        WHERE o.city_id = :city_id
          AND o.pm25 IS NOT NULL
        ORDER BY o.observed_at ASC
    """), {"city_id": city["id"]}).mappings().all()

    if not rows:
        raise ValueError(f"{city['name']}: tidak ada data PM2.5/cuaca yang cocok.")

    frame = pd.DataFrame([dict(row) for row in rows])
    frame["observed_at"] = pd.to_datetime(frame["observed_at"], utc=True)
    frame = frame.sort_values("observed_at").reset_index(drop=True)

    if frame["observed_at"].duplicated().any():
        raise ValueError(f"{city['name']}: timestamp observasi duplikat.")
    if frame["pm25"].isna().any():
        raise ValueError(f"{city['name']}: terdapat PM2.5 kosong.")
    return frame


def _metrics(errors: np.ndarray) -> dict:
    return {
        "mae": round(float(np.mean(np.abs(errors))), 4),
        "rmse": round(float(np.sqrt(np.mean(np.square(errors)))), 4),
        "bias": round(float(np.mean(errors)), 4),  # prediksi - aktual
    }


def run_backtest(db: Session, max_samples_per_city: int | None = None) -> dict:
    """Jalankan expanding-window walk-forward untuk horizon 6, 12, dan 24 jam.

    Setiap cutoff hanya menggunakan data sampai cutoff tersebut. Target aktual
    diambil tepat pada cutoff + horizon. Tidak menulis ke tabel production.
    """
    cities = db.execute(text("""
        SELECT id, code, name
        FROM cities
        WHERE is_active = TRUE
        ORDER BY name
    """)).mappings().all()

    if not cities:
        raise RuntimeError("Tidak ada kota aktif.")

    started_at = datetime.now(timezone.utc)
    run_id = db.execute(text("""
        INSERT INTO backtest_runs(started_at, status, model_label, notes)
        VALUES (:started, 'running', :label, :notes)
        RETURNING id
    """), {
        "started": started_at,
        "label": "UdaraKita Random Forest Bundle 2026-11-tuned-v1",
        "notes": (
            "Walk-forward expanding window; feature engineering memakai "
            "prediction_service._make_features; hanya data <= cutoff."
        ),
    }).scalar_one()
    db.commit()

    all_results = []
    skipped = []

    try:
        for city_row in cities:
            city = dict(city_row)
            try:
                frame = _load_city_history(db, city)
                n = len(frame)
                # cutoff i memerlukan 25 baris termasuk row saat cutoff.
                # target i+h harus tersedia di data aktual.
                max_cutoff = n - 1 - max(HORIZONS)
                cutoffs = list(range(MIN_HISTORY - 1, max_cutoff + 1))
                if max_samples_per_city is not None:
                    cutoffs = cutoffs[-max_samples_per_city:]

                if not cutoffs:
                    skipped.append({
                        "city_code": city["code"],
                        "reason": f"Data belum cukup: {n} baris; minimal {MIN_HISTORY + max(HORIZONS)}.",
                    })
                    continue

                for i in cutoffs:
                    history = frame.iloc[:i + 1].copy()
                    cutoff_time = history.iloc[-1]["observed_at"]
                    features = _make_features(history, city["name"])

                    for horizon in HORIZONS:
                        target_index = i + horizon
                        actual_row = frame.iloc[target_index]
                        target_time = actual_row["observed_at"]
                        actual = float(actual_row["pm25"])
                        model_info = _MODELS[horizon]
                        feature_names = model_info["features"]
                        x = pd.DataFrame(
                            [[features.get(name, 0) for name in feature_names]],
                            columns=feature_names,
                        )
                        predicted = max(0.0, float(model_info["model"].predict(x)[0]))
                        all_results.append({
                            "city_id": city["id"],
                            "city_code": city["code"],
                            "city_name": city["name"],
                            "cutoff_at": cutoff_time.to_pydatetime(),
                            "target_at": target_time.to_pydatetime(),
                            "horizon_hours": horizon,
                            "pm25_predicted": predicted,
                            "pm25_actual": actual,
                            "error": predicted - actual,
                            "absolute_error": abs(predicted - actual),
                            "squared_error": (predicted - actual) ** 2,
                        })
            except Exception as exc:
                logger.exception("Backtest dilewati untuk %s", city["code"])
                skipped.append({"city_code": city["code"], "reason": str(exc)})

        if not all_results:
            raise RuntimeError("Tidak ada sampel backtesting yang berhasil dibuat.")

        # Insert per batch; hasil backtest terpisah dari predictions production.
        db.execute(text("""
            INSERT INTO backtest_results(
                backtest_run_id, city_id, cutoff_at, target_at, horizon_hours,
                pm25_predicted, pm25_actual, error, absolute_error, squared_error
            )
            VALUES (
                :run_id, :city_id, :cutoff_at, :target_at, :horizon_hours,
                :pm25_predicted, :pm25_actual, :error, :absolute_error, :squared_error
            )
        """), [
            {"run_id": run_id, **row}
            for row in all_results
        ])

        summaries = []
        for horizon in HORIZONS:
            subset = [r for r in all_results if r["horizon_hours"] == horizon]
            if subset:
                err = np.array([r["error"] for r in subset], dtype=float)
                summaries.append({
                    "horizon_hours": horizon,
                    "samples": len(subset),
                    **_metrics(err),
                })

        city_summaries = []
        for city in cities:
            for horizon in HORIZONS:
                subset = [
                    r for r in all_results
                    if r["city_id"] == city["id"] and r["horizon_hours"] == horizon
                ]
                if subset:
                    err = np.array([r["error"] for r in subset], dtype=float)
                    city_summaries.append({
                        "city_code": city["code"],
                        "city_name": city["name"],
                        "horizon_hours": horizon,
                        "samples": len(subset),
                        **_metrics(err),
                    })

        finished_at = datetime.now(timezone.utc)
        db.execute(text("""
            UPDATE backtest_runs
            SET finished_at=:finished, status='completed',
                total_samples=:samples, summary=CAST(:summary AS jsonb),
                skipped_cities=CAST(:skipped AS jsonb)
            WHERE id=:run_id
        """), {
            "finished": finished_at,
            "samples": len(all_results),
            "summary": __import__("json").dumps({
                "overall": summaries,
                "by_city": city_summaries,
            }),
            "skipped": __import__("json").dumps(skipped),
            "run_id": run_id,
        })
        db.commit()

        return {
            "status": "completed",
            "backtest_run_id": run_id,
            "started_at": started_at.isoformat(),
            "finished_at": finished_at.isoformat(),
            "total_samples": len(all_results),
            "cities_processed": len({r["city_id"] for r in all_results}),
            "overall": summaries,
            "by_city": city_summaries,
            "skipped_cities": skipped,
        }

    except Exception as exc:
        db.rollback()
        # Record the failed run where possible.
        try:
            db.execute(text("""
                UPDATE backtest_runs
                SET finished_at=:finished, status='failed', error_message=:error
                WHERE id=:run_id
            """), {
                "finished": datetime.now(timezone.utc),
                "error": str(exc)[:4000],
                "run_id": run_id,
            })
            db.commit()
        except Exception:
            db.rollback()
        raise


def get_backtest_results(db: Session, run_id: int | None = None) -> dict:
    if run_id is None:
        run_id = db.execute(text("""
            SELECT id FROM backtest_runs
            ORDER BY started_at DESC LIMIT 1
        """)).scalar()
    if run_id is None:
        return {"status": "empty", "message": "Belum ada hasil backtesting."}

    run = db.execute(text("""
        SELECT id, started_at, finished_at, status, total_samples,
               summary, skipped_cities, error_message
        FROM backtest_runs WHERE id=:run_id
    """), {"run_id": run_id}).mappings().first()
    if not run:
        raise ValueError(f"Backtest run {run_id} tidak ditemukan.")
    return dict(run)
