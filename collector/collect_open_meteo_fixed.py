"""Collect recent hourly air-quality and weather data for all active UdaraKita cities.

Open-Meteo Air Quality values are CAMS/model estimates, not ground-station measurements.
This collector stores only timestamps up to the current UTC time in the observation tables.
"""
from __future__ import annotations

import argparse
import os
import sys
import time
from datetime import datetime, timezone
from typing import Any

import requests

API_BASE = os.getenv("UDARAKITA_API_BASE", "http://127.0.0.1:8000/api/v1").rstrip("/")
INGEST_KEY = os.getenv("UDARAKITA_INGEST_KEY", "")
AIR_URL = "https://air-quality-api.open-meteo.com/v1/air-quality"
WEATHER_URL = "https://api.open-meteo.com/v1/forecast"
AIR_VARS = ["pm2_5", "pm10", "nitrogen_dioxide", "sulphur_dioxide", "carbon_monoxide", "ozone"]
WEATHER_VARS = ["temperature_2m", "relative_humidity_2m", "wind_speed_10m",
                "wind_direction_10m", "precipitation", "pressure_msl", "boundary_layer_height"]


def get_json(url: str, params: dict[str, Any]) -> dict[str, Any]:
    last_error = None
    for attempt in range(1, 4):
        try:
            response = requests.get(url, params=params, timeout=45)
            response.raise_for_status()
            data = response.json()
            if data.get("error"):
                raise RuntimeError(data.get("reason", "API returned an error"))
            return data
        except (requests.RequestException, ValueError, RuntimeError) as exc:
            last_error = exc
            if attempt < 3:
                time.sleep(attempt * 2)
    raise RuntimeError(f"Gagal mengambil {url}: {last_error}")


def post_batch(path: str, key: str, items: list[dict[str, Any]]) -> int:
    """Upload small idempotent batches; retry transient network/server failures."""
    if not items:
        return 0

    batch_size = 25
    total_stored = 0
    url = f"{API_BASE}/ingest/{path}"
    headers = {"X-Ingest-Key": key}

    for start in range(0, len(items), batch_size):
        batch = items[start:start + batch_size]
        last_error = None

        for attempt in range(1, 4):
            try:
                response = requests.post(
                    url,
                    json={"observations": batch},
                    headers=headers,
                    timeout=(15, 120),
                )
                response.raise_for_status()
                total_stored += int(response.json().get("records", 0))
                print(
                    f"Upload {path}: batch {start // batch_size + 1}/"
                    f"{(len(items) + batch_size - 1) // batch_size} "
                    f"({len(batch)} records) berhasil."
                )
                last_error = None
                break
            except (requests.RequestException, ValueError) as exc:
                last_error = exc
                if attempt < 3:
                    wait_seconds = attempt * 5
                    print(
                        f"PERINGATAN: upload {path} batch "
                        f"{start // batch_size + 1} gagal (percobaan {attempt}/3): "
                        f"{exc}. Coba lagi dalam {wait_seconds} detik.",
                        file=sys.stderr,
                    )
                    time.sleep(wait_seconds)

        if last_error is not None:
            raise RuntimeError(
                f"Gagal mengirim {path} batch {start // batch_size + 1} "
                f"setelah 3 percobaan: {last_error}"
            ) from last_error

    return total_stored


def utc_timestamp(value: str) -> datetime:
    dt = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if dt.tzinfo is None:
        dt = dt.replace(tzinfo=timezone.utc)
    return dt.astimezone(timezone.utc)


def hourly_records(data: dict[str, Any], city_code: str, now: datetime,
                   variables: list[str]) -> list[tuple[datetime, dict[str, Any]]]:
    hourly = data.get("hourly") or {}
    times = hourly.get("time") or []
    records = []
    for i, raw_time in enumerate(times):
        stamp = utc_timestamp(raw_time)
        # Do not store forecast timestamps as observations.
        if stamp > now:
            continue
        values = {name: (hourly.get(name) or [None] * len(times))[i] for name in variables}
        if not any(v is not None for v in values.values()):
            continue
        records.append((stamp, values))
    return records


def collect_city(city: dict[str, Any], past_days: int, now: datetime,
                 session: requests.Session) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    code = city["code"]
    lat, lon = city["lat"], city["lon"]
    air = get_json(AIR_URL, {
        "latitude": lat, "longitude": lon, "hourly": ",".join(AIR_VARS),
        "past_days": past_days, "forecast_days": 1, "timezone": "UTC",
    })
    weather = get_json(WEATHER_URL, {
        "latitude": lat, "longitude": lon, "hourly": ",".join(WEATHER_VARS),
        "past_days": past_days, "forecast_days": 1, "timezone": "UTC",
        "wind_speed_unit": "ms",
    })

    air_items = []
    for stamp, values in hourly_records(air, code, now, AIR_VARS):
        pm25 = values.get("pm2_5")
        if pm25 is None:
            continue
        air_items.append({
            "city_code": code, "observed_at": stamp.isoformat(), "pm25": pm25,
            "pm10": values.get("pm10"), "source_code": "open_meteo_air",
            "raw_payload": {"provider": "Open-Meteo Air Quality / CAMS", **values},
        })

    weather_items = []
    mapping = {
        "temperature_c": "temperature_2m", "relative_humidity": "relative_humidity_2m",
        "wind_speed_ms": "wind_speed_10m", "wind_direction_deg": "wind_direction_10m",
        "precipitation_mm": "precipitation", "pressure_hpa": "pressure_msl",
        "boundary_layer_height_m": "boundary_layer_height",
    }
    for stamp, values in hourly_records(weather, code, now, WEATHER_VARS):
        item = {"city_code": code, "observed_at": stamp.isoformat(),
                "source_code": "open_meteo_weather", "raw_payload": {"provider": "Open-Meteo Weather", **values}}
        item.update({target: values.get(source) for target, source in mapping.items()})
        weather_items.append(item)
    return air_items, weather_items


def main() -> int:
    parser = argparse.ArgumentParser(description="Ambil data Open-Meteo untuk 10 kota UdaraKita")
    parser.add_argument("--past-days", type=int, default=2, help="Jumlah hari historis yang diambil (1-90; default 2)")
    args = parser.parse_args()
    if not 1 <= args.past_days <= 90:
        parser.error("--past-days harus antara 1 dan 90")
    if not INGEST_KEY:
        print("ERROR: set environment variable UDARAKITA_INGEST_KEY terlebih dahulu.", file=sys.stderr)
        return 2

    now = datetime.now(timezone.utc).replace(minute=0, second=0, microsecond=0)
    session = requests.Session()
    health = session.get(f"{API_BASE}/health/db", timeout=15)
    health.raise_for_status()
    cities_response = session.get(f"{API_BASE}/cities", timeout=15)
    cities_response.raise_for_status()
    cities = cities_response.json()
    if len(cities) != 10:
        print(f"PERINGATAN: API mengembalikan {len(cities)} kota aktif, bukan 10.")

    all_air: list[dict[str, Any]] = []
    all_weather: list[dict[str, Any]] = []
    failures = []
    print(f"Mulai koleksi {len(cities)} kota | {now.isoformat()} | past_days={args.past_days}")
    for index, city in enumerate(cities, start=1):
        try:
            air, weather = collect_city(city, args.past_days, now, session)
            all_air.extend(air)
            all_weather.extend(weather)
            print(f"[{index}/{len(cities)}] {city['name']}: {len(air)} data kualitas udara, {len(weather)} data cuaca")
        except Exception as exc:
            failures.append((city.get("name", city.get("code", "?")), str(exc)))
            print(f"[{index}/{len(cities)}] GAGAL {city.get('name')}: {exc}")

    stored_air = post_batch("observations", INGEST_KEY, all_air)
    stored_weather = post_batch("weather", INGEST_KEY, all_weather)
    print("\nRINGKASAN")
    print(f"Kota aktif        : {len(cities)}")
    print(f"Data PM2.5 dikirim: {stored_air}")
    print(f"Data cuaca dikirim: {stored_weather}")
    print(f"Kota gagal        : {len(failures)}")
    print("Provenance PM2.5  : Open-Meteo Air Quality / CAMS (estimasi model, bukan ground truth)")
    print("Data masa depan   : tidak disimpan ke tabel observasi")
    if failures:
        print("PERINGATAN: sebagian kota gagal diambil; data kota lain tetap berhasil diproses.")
        for name, error in failures:
            print(f"- {name}: {error}")
        # Partial source outages should not block prediction generation for
        # cities whose observations were collected successfully.
    if not all_air:
        print("ERROR: tidak ada observasi PM2.5 yang berhasil dikumpulkan.", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
