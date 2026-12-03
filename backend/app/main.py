from datetime import datetime, timezone, timedelta
from typing import Optional
from .ai_service import ask_gemini
import json
import logging
import os
import subprocess
import sys
import threading
import re
from collections import deque
from contextlib import asynccontextmanager
from pathlib import Path

from apscheduler.schedulers.background import BackgroundScheduler
from fastapi import FastAPI, Depends, HTTPException, Header, BackgroundTasks
from fastapi.middleware.cors import CORSMiddleware
from pydantic import BaseModel, Field
from sqlalchemy import text
from sqlalchemy.orm import Session
from .backtesting_service import run_backtest, get_backtest_results
from .config import settings
from .database import get_db
from .prediction_service import run_predictions

logger = logging.getLogger("udarakita.scheduler")

# Project root: .../udarakita_integration
PROJECT_ROOT = Path(__file__).resolve().parents[2]
COLLECTOR_SCRIPT = PROJECT_ROOT / "collector" / "collect_open_meteo_fixed.py"

# Riwayat runtime disimpan di memori proses (maksimal 50 eksekusi).
collector_history = deque(maxlen=50)

collector_lock = threading.Lock()

def open_db_session():
    """Create a short-lived SQLAlchemy session from the existing get_db dependency."""
    generator = get_db()
    db = next(generator)
    return generator, db

def persist_run_start(record: dict):
    generator, db = open_db_session()
    try:
        row_id = db.execute(text("""
            INSERT INTO collector_execution_logs
                (trigger_type, started_at, status, output_tail, summary)
            VALUES (:trigger, :started, 'running', CAST(:output AS jsonb), CAST(:summary AS jsonb))
            RETURNING id
        """), {
            "trigger": record["trigger"],
            "started": record["started_at"],
            "output": json.dumps([]),
            "summary": json.dumps([]),
        }).scalar_one()
        db.commit()
        return row_id
    finally:
        generator.close()

def persist_run_finish(record: dict):
    if not record.get("database_id"):
        return
    pm25_count = weather_count = failed_cities = None
    for line in record.get("output_tail", []):
        match = re.search(r"Data PM2\.5 dikirim\s*:\s*(\d+)", line)
        if match: pm25_count = int(match.group(1))
        match = re.search(r"Data cuaca dikirim\s*:\s*(\d+)", line)
        if match: weather_count = int(match.group(1))
        match = re.search(r"Kota gagal\s*:\s*(\d+)", line)
        if match: failed_cities = int(match.group(1))

    generator, db = open_db_session()
    try:
        db.execute(text("""
            UPDATE collector_execution_logs
            SET finished_at=:finished, status=:status, exit_code=:exit_code,
                pm25_records=:pm25, weather_records=:weather,
                failed_cities=:failed, summary=CAST(:summary AS jsonb),
                output_tail=CAST(:output AS jsonb), error_message=:error
            WHERE id=:id
        """), {
            "finished": record["finished_at"],
            "status": record["status"],
            "exit_code": record.get("exit_code"),
            "pm25": pm25_count,
            "weather": weather_count,
            "failed": failed_cities,
            "summary": json.dumps(record.get("summary") or []),
            "output": json.dumps(record.get("output_tail") or []),
            "error": record.get("error"),
            "id": record["database_id"],
        })
        db.commit()
    finally:
        generator.close()

def run_data_collector(trigger: str = "scheduled") -> dict:
    """Run the existing Open-Meteo collector and record its execution."""
    if not collector_lock.acquire(blocking=False):
        logger.warning("Collector dilewati: eksekusi lain masih berjalan.")
        return {"status": "skipped", "reason": "collector_already_running"}

    started_at = datetime.now(timezone.utc)
    run_record = {
        "trigger": trigger,
        "started_at": started_at.isoformat(),
        "finished_at": None,
        "status": "running",
        "exit_code": None,
        "summary": None,
        "output_tail": [],
        "error": None,
    }
    collector_history.appendleft(run_record)

    try:
        run_record["database_id"] = persist_run_start(run_record)
    except Exception as db_exc:
        logger.exception("Gagal menyimpan awal log collector ke PostgreSQL.")
        run_record["database_error"] = str(db_exc)

    try:
        if not settings.ingest_api_key:
            raise RuntimeError("INGEST_API_KEY belum dikonfigurasi.")
        if not COLLECTOR_SCRIPT.is_file():
            raise FileNotFoundError(f"Collector tidak ditemukan: {COLLECTOR_SCRIPT}")

        env = os.environ.copy()
        env["UDARAKITA_INGEST_KEY"] = settings.ingest_api_key
        env.setdefault("UDARAKITA_API_BASE", "http://127.0.0.1:8000/api/v1")

        command = [sys.executable, str(COLLECTOR_SCRIPT), "--past-days", "2"]
        logger.info("Memulai collector (%s).", trigger)

        result = subprocess.run(
            command,
            cwd=str(PROJECT_ROOT),
            env=env,
            capture_output=True,
            text=True,
            timeout=1200,
            check=False,
        )

        output_lines = (result.stdout or "").splitlines()
        error_lines = (result.stderr or "").splitlines()
        run_record["exit_code"] = result.returncode
        run_record["output_tail"] = (output_lines + error_lines)[-20:]

        for line in output_lines:
            logger.info("[collector] %s", line)
        for line in error_lines:
            logger.warning("[collector] %s", line)

        # Simpan baris ringkasan collector bila tersedia.
        summary_lines = [line for line in output_lines if "RINGKASAN" in line or
                         "Data PM2.5 dikirim" in line or "Data cuaca dikirim" in line or
                         "Kota gagal" in line]
        run_record["summary"] = summary_lines[-8:]

        if result.returncode == 0:
            run_record["status"] = "success"
            logger.info("Collector selesai dengan sukses.")
        else:
            run_record["status"] = "failed"
            run_record["error"] = f"Collector exit code {result.returncode}"
            logger.error(run_record["error"])

    except subprocess.TimeoutExpired:
        run_record["status"] = "failed"
        run_record["error"] = "Collector melewati batas waktu 20 menit."
        logger.exception(run_record["error"])
    except Exception as exc:
        run_record["status"] = "failed"
        run_record["error"] = str(exc)
        logger.exception("Gagal menjalankan collector.")
    finally:
        run_record["finished_at"] = datetime.now(timezone.utc).isoformat()
        try:
            persist_run_finish(run_record)
        except Exception:
            logger.exception("Gagal memperbarui log collector di PostgreSQL.")
        collector_lock.release()

    return run_record

scheduler = BackgroundScheduler(timezone="UTC")

@asynccontextmanager
async def lifespan(app: FastAPI):
    # Jalankan pertama kali setelah 1 jam; tidak mengulang koleksi saat API restart.
    scheduler.add_job(
        run_data_collector,
        trigger="interval",
        hours=1,
        id="open_meteo_hourly_collector",
        name="Open-Meteo hourly collector",
        replace_existing=True,
        next_run_time=datetime.now(timezone.utc) + timedelta(hours=1),
        max_instances=1,
        coalesce=True,
        misfire_grace_time=900,
    )
    scheduler.start()
    logger.info("Scheduler aktif. Collector berikutnya berjalan sekitar 1 jam lagi.")
    try:
        yield
    finally:
        if scheduler.running:
            scheduler.shutdown(wait=False)
        logger.info("Scheduler dihentikan.")

app = FastAPI(title=settings.app_name, version="1.0.0", lifespan=lifespan)

@app.get(f"{settings.api_v1_prefix}/admin/scheduler/status")
def scheduler_status(x_ingest_key: str = Header(default="")):
    """Return scheduler/job status. Protected with the existing ingest key."""
    if x_ingest_key != settings.ingest_api_key:
        raise HTTPException(401, "Ingest key tidak valid")

    job = scheduler.get_job("open_meteo_hourly_collector")
    return {
        "scheduler_running": scheduler.running,
        "job_id": job.id if job else None,
        "job_name": job.name if job else None,
        "job_next_run": job.next_run_time.isoformat() if job and job.next_run_time else None,
        "job_trigger": str(job.trigger) if job else None,
        "interval_hours": 1,
        "collector_script_exists": COLLECTOR_SCRIPT.is_file(),
    }


@app.post(f"{settings.api_v1_prefix}/admin/collector/run", status_code=202)
def run_collector_now(
    background_tasks: BackgroundTasks,
    x_ingest_key: str = Header(default=""),
):
    """Queue a one-off collector run. Protected by the ingest key."""
    if x_ingest_key != settings.ingest_api_key:
        raise HTTPException(401, "Ingest key tidak valid")
    if not scheduler.running:
        raise HTTPException(503, "Scheduler belum aktif")
    if collector_lock.locked():
        raise HTTPException(409, "Collector sedang berjalan")
    background_tasks.add_task(run_data_collector, "manual")
    return {"status": "accepted", "message": "Collector dijadwalkan untuk segera berjalan."}


@app.get(f"{settings.api_v1_prefix}/admin/collector/history")
def collector_run_history(x_ingest_key: str = Header(default="")):
    """Return recent collector runs recorded by this API process."""
    if x_ingest_key != settings.ingest_api_key:
        raise HTTPException(401, "Ingest key tidak valid")
    db_generator, db = open_db_session()
    try:
        rows = db.execute(text("""
            SELECT id, trigger_type, started_at, finished_at, status, exit_code,
                   pm25_records, weather_records, failed_cities, summary,
                   output_tail, error_message
            FROM collector_execution_logs
            ORDER BY started_at DESC
            LIMIT 50
        """)).mappings().all()
        return {
            "count": len(rows),
            "history": [dict(row) for row in rows],
            "storage": "PostgreSQL",
        }
    finally:
        db_generator.close()

app.add_middleware(CORSMiddleware, allow_origins=settings.allowed_origins,
                   allow_credentials=False, allow_methods=["GET","POST"],
                   allow_headers=["Content-Type","X-Ingest-Key"])

class ChatRequest(BaseModel):
    message: str = Field(min_length=1, max_length=1000)
    context: dict = Field(default_factory=dict)
class HealthRequest(BaseModel):
    context: dict = Field(default_factory=dict)
    profile: str = "umum"
    activity: str = "santai"
class PredictionItem(BaseModel):
    city_code: str
    horizon_hours: int = Field(ge=1, le=72)
    pm25: float = Field(ge=0)
    target_at: datetime
    lower_bound: Optional[float] = Field(default=None, ge=0)
    upper_bound: Optional[float] = Field(default=None, ge=0)
    explanation: Optional[dict] = None
class PredictionBatch(BaseModel):
    model_name: str
    model_version: str
    run_at: datetime = Field(default_factory=lambda: datetime.now(timezone.utc))
    input_data_cutoff: Optional[datetime] = None
    notes: Optional[str] = None
    predictions: list[PredictionItem]
class ObservationItem(BaseModel):
    city_code: str
    observed_at: datetime
    pm25: float = Field(ge=0)
    source_code: str
    pm10: Optional[float] = Field(default=None, ge=0)
    raw_payload: Optional[dict] = None
class ObservationBatch(BaseModel):
    observations: list[ObservationItem]

class WeatherItem(BaseModel):
    city_code: str
    observed_at: datetime
    source_code: str = "open_meteo_weather"
    temperature_c: Optional[float] = None
    relative_humidity: Optional[float] = Field(default=None, ge=0, le=100)
    wind_speed_ms: Optional[float] = Field(default=None, ge=0)
    wind_direction_deg: Optional[float] = Field(default=None, ge=0, le=360)
    precipitation_mm: Optional[float] = Field(default=None, ge=0)
    pressure_hpa: Optional[float] = Field(default=None, ge=0)
    boundary_layer_height_m: Optional[float] = Field(default=None, ge=0)
    raw_payload: Optional[dict] = None

class WeatherBatch(BaseModel):
    observations: list[WeatherItem]

def category(v):
    if v <= 15.5: return "Baik"
    if v <= 55.4: return "Sedang"
    if v <= 150.4: return "Tidak Sehat"
    if v <= 250.4: return "Sangat Tidak Sehat"
    return "Berbahaya"
def ispu(v):
    bands=[(0,15.5,0,50),(15.5,55.4,50,100),(55.4,150.4,100,200),(150.4,250.4,200,300),(250.4,500,300,500)]
    for a,b,x,y in bands:
        if v <= b: return round(x+(y-x)*(v-a)/(b-a))
    return 500

def get_city_air_quality(db: Session, city_name: str):
    """Mengambil data kota sekaligus memvalidasi kesegaran observasi dan prediksi."""

    now = datetime.now(timezone.utc)

    city = db.execute(
        text("""
            SELECT id, code, name
            FROM cities
            WHERE is_active = TRUE
              AND (
                LOWER(name) = LOWER(:city)
                OR LOWER(code) = LOWER(:city)
              )
            LIMIT 1
        """),
        {"city": city_name.strip()}
    ).mappings().first()

    if city is None:
        return {
            "status": "not_found",
            "message": f"Kota {city_name} tidak ditemukan."
        }

    # Ambil observasi PM2.5 terbaru
    observation = db.execute(
        text("""
            SELECT observed_at, pm25
            FROM air_quality_observations
            WHERE city_id = :city_id
              AND pm25 IS NOT NULL
            ORDER BY observed_at DESC
            LIMIT 1
        """),
        {"city_id": city["id"]}
    ).mappings().first()

    observation_data = None

    if observation:
        observed_at = observation["observed_at"]

        if observed_at.tzinfo is None:
            observed_at = observed_at.replace(tzinfo=timezone.utc)

        age_hours = max(
            0,
            (now - observed_at.astimezone(timezone.utc)).total_seconds() / 3600
        )

        observation_data = {
            "pm25": float(observation["pm25"]),
            "observed_at": observed_at.isoformat(),
            "data_age_hours": round(age_hours, 2),
            "is_stale": age_hours > 2,
            "data_status": "fresh" if age_hours <= 2 else "stale"
        }

    # Ambil satu prediction run terbaru agar seluruh horizon konsisten
    forecast_rows = db.execute(
        text("""
            WITH latest_run AS (
                SELECT run_id, generated_at
                FROM predictions
                WHERE city_id = :city_id
                ORDER BY generated_at DESC
                LIMIT 1
            )
            SELECT
                p.horizon_hours,
                p.pm25_predicted,
                p.target_at,
                lr.generated_at
            FROM predictions p
            JOIN latest_run lr ON p.run_id = lr.run_id
            WHERE p.city_id = :city_id
            ORDER BY p.horizon_hours
        """),
        {"city_id": city["id"]}
    ).mappings().all()

    forecast_data = {}

    for row in forecast_rows:
        generated_at = row["generated_at"]

        if generated_at.tzinfo is None:
            generated_at = generated_at.replace(tzinfo=timezone.utc)

        forecast_age = max(
            0,
            (now - generated_at.astimezone(timezone.utc)).total_seconds() / 3600
        )

        forecast_data[f"{row['horizon_hours']}h"] = {
            "pm25": float(row["pm25_predicted"]),
            "target_at": row["target_at"].isoformat(),
            "generated_at": generated_at.isoformat(),
            "data_age_hours": round(forecast_age, 2),
            "is_stale": forecast_age > 2
        }

    # Status keseluruhan data observasi
    if observation_data is None:
        data_status = "unavailable"
    elif observation_data["is_stale"]:
        data_status = "stale"
    else:
        data_status = "fresh"

    return {
        "status": "success",
        "city": city["name"],
        "city_code": city["code"],
        "data_status": data_status,
        "observation": observation_data,
        "forecast": forecast_data
    }


@app.post(f"{settings.api_v1_prefix}/admin/predictions/run")
def run_model_predictions(x_ingest_key: str = Header(default=""), db: Session = Depends(get_db)):
    """Generate one batch of 6h/12h/24h predictions for all eligible cities."""
    if x_ingest_key != settings.ingest_api_key:
        raise HTTPException(401, "Ingest key tidak valid")
    try:
        return run_predictions(db)
    except FileNotFoundError as exc:
        db.rollback()
        raise HTTPException(500, f"Artifact model tidak lengkap: {exc}") from exc
    except Exception as exc:
        db.rollback()
        logger.exception("Prediction run gagal")
        raise HTTPException(500, f"Prediction run gagal: {exc}") from exc


@app.get("/health")
def health():
    return {"status":"ok","service":"udarakita-api"}

@app.get(f"{settings.api_v1_prefix}/health/db")
def db_health(db: Session = Depends(get_db)):
    try:
        db.execute(text("SELECT 1"))
        return {
            "status": "ok",
            "database": "connected"
        }
    except Exception as exc:
        logger.exception("DATABASE CONNECTION FAILED")
        raise HTTPException(
            status_code=503,
            detail="Database belum dapat dihubungi"
        ) from exc

@app.get(f"{settings.api_v1_prefix}/cities")
def cities(db: Session=Depends(get_db)):
    rows=db.execute(text("SELECT code,name,latitude AS lat,longitude AS lon FROM cities WHERE is_active ORDER BY name")).mappings()
    return [dict(x) for x in rows]

@app.get(f"{settings.api_v1_prefix}/observations/history")
def observation_history(
    city_code: str,
    hours: int = 24,
    db: Session = Depends(get_db),
):
    """Return real PM2.5 observations for one city over the requested time window."""
    city_code = city_code.strip().lower()
    if not city_code:
        raise HTTPException(status_code=400, detail="city_code wajib diisi")
    if hours < 1 or hours > 720:
        raise HTTPException(
            status_code=400,
            detail="hours harus berada di antara 1 dan 720",
        )

    city = db.execute(
        text("""
            SELECT id, code, name
            FROM cities
            WHERE code = :city_code AND is_active = TRUE
        """),
        {"city_code": city_code},
    ).mappings().first()

    if city is None:
        raise HTTPException(status_code=404, detail=f"Kota tidak ditemukan: {city_code}")

    rows = db.execute(
        text("""
            SELECT observed_at, pm25
            FROM air_quality_observations
            WHERE city_id = :city_id
              AND pm25 IS NOT NULL
              AND observed_at >= NOW() - (:hours * INTERVAL '1 hour')
            ORDER BY observed_at ASC
            LIMIT 1000
        """),
        {"city_id": city["id"], "hours": hours},
    ).mappings().all()

    return {
        "city_code": city["code"],
        "city_name": city["name"],
        "hours": hours,
        "count": len(rows),
        "observations": [
            {
                "observed_at": row["observed_at"].isoformat(),
                "pm25": float(row["pm25"]),
            }
            for row in rows
        ],
    }


@app.get(f"{settings.api_v1_prefix}/dashboard/cities")
def dashboard(db: Session=Depends(get_db)):
    rows=db.execute(text("""
      WITH obs AS (
        SELECT DISTINCT ON(city_id) city_id,pm25,observed_at
        FROM air_quality_observations WHERE pm25 IS NOT NULL
        ORDER BY city_id,observed_at DESC
      ), latest AS (
        SELECT DISTINCT ON(city_id) city_id,run_id
        FROM predictions ORDER BY city_id,generated_at DESC
      )
      SELECT c.code AS id,c.name,c.longitude AS lon,c.latitude AS lat,o.pm25 AS now,
        MAX(p.pm25_predicted) FILTER(WHERE p.horizon_hours=6) h6,
        MAX(p.pm25_predicted) FILTER(WHERE p.horizon_hours=12) h12,
        MAX(p.pm25_predicted) FILTER(WHERE p.horizon_hours=24) h24
      FROM cities c JOIN obs o ON o.city_id=c.id
      JOIN latest l ON l.city_id=c.id
      JOIN predictions p ON p.city_id=c.id AND p.run_id=l.run_id
      WHERE c.is_active
      GROUP BY c.id,c.code,c.name,c.longitude,c.latitude,o.pm25
      HAVING COUNT(DISTINCT p.horizon_hours) FILTER(WHERE p.horizon_hours IN(6,12,24))=3
      ORDER BY c.name
    """)).mappings().all()
    return [{"id":r["id"],"name":r["name"],"lon":r["lon"],"lat":r["lat"],
             "now":float(r["now"]),"f":[float(r["h6"]),float(r["h12"]),float(r["h24"])],
             "hot":0,"seed":abs(hash(r["id"]))%999} for r in rows]

@app.post(f"{settings.api_v1_prefix}/health/recommendations")
def health_recommendation(p: HealthRequest, db: Session=Depends(get_db)):
    c=p.context or {}; city=c.get("city","kota pilihan")
    pm=float(c.get("pm25_now") or 0); fc=c.get("forecast") or {}
    worst=max([pm]+[float(v or 0) for v in fc.values()]); level=category(worst)
    if p.activity=="dalam": tips=["Utamakan aktivitas di dalam ruangan dan tutup jendela bila udara luar memburuk."]
    elif worst<=15.5: tips=["Kualitas udara tergolong baik; aktivitas luar ruangan umumnya dapat dilakukan."]
    elif worst<=55.4: tips=["Kelompok sensitif sebaiknya membatasi aktivitas berat berkepanjangan."]
    elif worst<=150.4: tips=["Kurangi durasi aktivitas luar ruangan dan pilih ruang tertutup."]
    else: tips=["Hindari aktivitas luar ruangan dan utamakan ruang dengan udara lebih bersih."]
    if p.activity=="berat" and worst>15.5: tips.append("Pertimbangkan memindahkan olahraga berat ke dalam ruangan.")
    if p.profile!="umum" and worst>15.5: tips.append("Pantau gejala dan ikuti arahan tenaga kesehatan.")
    if worst>55.4: tips.append("Jika harus keluar, gunakan respirator partikulat yang pas seperti N95/KN95.")
    answer=f"{city}: prakiraan terburuk {level}. "+" ".join(tips)
    db.execute(text("""INSERT INTO interaction_logs(interaction_type,assistant_message,context)
      VALUES('health_recommendation',:a,CAST(:c AS jsonb))"""),
      {"a":answer,"c":json.dumps({"profile":p.profile,"activity":p.activity,"context":c})})
    db.commit()
    return {"text":answer,"disclaimer":"Panduan umum, bukan diagnosis atau pengganti saran dokter."}


@app.post(f"{settings.api_v1_prefix}/chat")
def chat(p: ChatRequest, db: Session = Depends(get_db)):
    c = p.context or {}

    context_data = json.dumps(
        c,
        ensure_ascii=False,
        default=str
    )

    prompt = f"""
Kamu adalah UdaraKita AI, asisten cerdas untuk kualitas
udara dan lingkungan di Indonesia.

TUGAS:
- Jawab pertanyaan pengguna secara natural dan fleksibel.
- Gunakan Bahasa Indonesia yang mudah dipahami.
- Pahami maksud pertanyaan, bukan hanya kata kuncinya.
- Jelaskan PM2.5, ISPU, polusi, dan dampaknya.
- Berikan saran praktis yang relevan.
- Gunakan konteks yang tersedia jika relevan.

ATURAN DATA:
- Gunakan hanya angka yang tersedia dalam konteks.
- Jangan mengarang hasil pengukuran atau prediksi.
- Jika informasi tidak tersedia, katakan dengan jujur.
- Jangan menganggap konteks kosong sebagai PM2.5 bernilai nol.
- Bedakan data observasi dengan hasil prediksi.

KONTEKS UDARAKITA:
{context_data}

PERTANYAAN PENGGUNA:
{p.message}

Berikan jawaban yang informatif, ramah, dan tidak bertele-tele.
"""

    # Meminta Gemini menghasilkan jawaban
    a = ask_gemini(
    prompt,
    city_lookup=lambda city_name: get_city_air_quality(db, city_name),
    fallback_message=p.message,
    fallback_context=c
)


    # Simpan percakapan ke database
    db.execute(
        text("""
            INSERT INTO interaction_logs(
                interaction_type,
                user_message,
                assistant_message,
                context
            )
            VALUES(
                'chat',
                :q,
                :a,
                CAST(:c AS jsonb)
            )
        """),
        {
            "q": p.message,
            "a": a,
            "c": context_data
        }
    )

    db.commit()

    return {"text": a}


@app.post(f"{settings.api_v1_prefix}/ingest/observations")
def ingest_observations(p: ObservationBatch, x_ingest_key: str=Header(default=""), db: Session=Depends(get_db)):
    if x_ingest_key != settings.ingest_api_key:
        raise HTTPException(401, "Ingest key tidak valid")
    if not p.observations:
        raise HTTPException(400, "Observations kosong")
    for x in p.observations:
        city_id = db.execute(text("SELECT id FROM cities WHERE code=:c AND is_active"),
                             {"c": x.city_code}).scalar()
        source_id = db.execute(text("SELECT id FROM data_sources WHERE code=:s AND is_active"),
                               {"s": x.source_code}).scalar()
        if city_id is None:
            raise HTTPException(404, f"Kota tidak ditemukan: {x.city_code}")
        if source_id is None:
            raise HTTPException(404, f"Sumber data tidak ditemukan: {x.source_code}")
        db.execute(text("""INSERT INTO air_quality_observations
          (city_id,source_id,observed_at,pm25,pm10,raw_payload)
          VALUES(:city,:source,:at,:pm25,:pm10,CAST(:raw AS jsonb))
          ON CONFLICT(city_id,source_id,observed_at) DO UPDATE
          SET pm25=EXCLUDED.pm25,pm10=EXCLUDED.pm10,raw_payload=EXCLUDED.raw_payload"""),
          {"city":city_id,"source":source_id,"at":x.observed_at,"pm25":x.pm25,
           "pm10":x.pm10,"raw":json.dumps(x.raw_payload) if x.raw_payload else None})
    db.commit()
    return {"status":"stored","records":len(p.observations)}


@app.post(f"{settings.api_v1_prefix}/ingest/weather")
def ingest_weather(p: WeatherBatch, x_ingest_key: str=Header(default=""), db: Session=Depends(get_db)):
    if x_ingest_key != settings.ingest_api_key:
        raise HTTPException(401, "Ingest key tidak valid")
    if not p.observations:
        raise HTTPException(400, "Weather observations kosong")

    for x in p.observations:
        city_id = db.execute(
            text("SELECT id FROM cities WHERE code=:c AND is_active"),
            {"c": x.city_code}
        ).scalar()
        source_id = db.execute(
            text("SELECT id FROM data_sources WHERE code=:s AND is_active"),
            {"s": x.source_code}
        ).scalar()

        if city_id is None:
            raise HTTPException(404, f"Kota tidak ditemukan: {x.city_code}")
        if source_id is None:
            raise HTTPException(404, f"Sumber data tidak ditemukan: {x.source_code}")

        db.execute(text("""
            INSERT INTO weather_observations (
                city_id, source_id, observed_at, temperature_c,
                relative_humidity, wind_speed_ms, wind_direction_deg,
                precipitation_mm, pressure_hpa, boundary_layer_height_m,
                raw_payload
            )
            VALUES (
                :city, :source, :at, :temperature, :humidity,
                :wind_speed, :wind_direction, :precipitation,
                :pressure, :boundary_layer, CAST(:raw AS jsonb)
            )
            ON CONFLICT(city_id, source_id, observed_at) DO UPDATE SET
                temperature_c = EXCLUDED.temperature_c,
                relative_humidity = EXCLUDED.relative_humidity,
                wind_speed_ms = EXCLUDED.wind_speed_ms,
                wind_direction_deg = EXCLUDED.wind_direction_deg,
                precipitation_mm = EXCLUDED.precipitation_mm,
                pressure_hpa = EXCLUDED.pressure_hpa,
                boundary_layer_height_m = EXCLUDED.boundary_layer_height_m,
                raw_payload = EXCLUDED.raw_payload
        """), {
            "city": city_id,
            "source": source_id,
            "at": x.observed_at,
            "temperature": x.temperature_c,
            "humidity": x.relative_humidity,
            "wind_speed": x.wind_speed_ms,
            "wind_direction": x.wind_direction_deg,
            "precipitation": x.precipitation_mm,
            "pressure": x.pressure_hpa,
            "boundary_layer": x.boundary_layer_height_m,
            "raw": json.dumps(x.raw_payload) if x.raw_payload is not None else None
        })

    db.commit()
    return {"status": "stored", "records": len(p.observations)}

@app.post(f"{settings.api_v1_prefix}/ingest/predictions")
def ingest(p: PredictionBatch, x_ingest_key: str=Header(default=""), db: Session=Depends(get_db)):
    if x_ingest_key != settings.ingest_api_key: raise HTTPException(401,"Ingest key tidak valid")
    if not p.predictions: raise HTTPException(400,"Predictions kosong")
    model_id=db.execute(text("""INSERT INTO model_versions(model_name,version,is_active)
      VALUES(:n,:v,TRUE) ON CONFLICT(model_name,version) DO UPDATE SET is_active=TRUE RETURNING id"""),
      {"n":p.model_name,"v":p.model_version}).scalar_one()
    run_id=db.execute(text("""INSERT INTO prediction_runs(model_version_id,run_at,input_data_cutoff,notes)
      VALUES(:m,:r,:cut,:notes) RETURNING id"""),
      {"m":model_id,"r":p.run_at,"cut":p.input_data_cutoff,"notes":p.notes}).scalar_one()
    for x in p.predictions:
        city_id=db.execute(text("SELECT id FROM cities WHERE code=:c AND is_active"),{"c":x.city_code}).scalar()
        if city_id is None: raise HTTPException(404,f"Kota tidak ditemukan: {x.city_code}")
        db.execute(text("""INSERT INTO predictions(run_id,city_id,generated_at,target_at,horizon_hours,
          pm25_predicted,lower_bound,upper_bound,predicted_ispu,predicted_category,explanation)
          VALUES(:run,:city,:gen,:target,:h,:pm,:lo,:hi,:ispu,:cat,CAST(:ex AS jsonb))"""),
          {"run":run_id,"city":city_id,"gen":p.run_at,"target":x.target_at,"h":x.horizon_hours,
           "pm":x.pm25,"lo":x.lower_bound,"hi":x.upper_bound,"ispu":ispu(x.pm25),
           "cat":category(x.pm25),"ex":json.dumps(x.explanation) if x.explanation else None})
    db.commit()
    return {"status":"stored","run_id":str(run_id),"records":len(p.predictions)}

@app.post(f"{settings.api_v1_prefix}/admin/backtesting/run")
def run_historical_backtest(
    x_ingest_key: str = Header(default=""),
    db: Session = Depends(get_db),
):
    """Jalankan walk-forward backtesting. Dilindungi ingest key."""
    if x_ingest_key != settings.ingest_api_key:
        raise HTTPException(401, "Ingest key tidak valid")
    try:
        return run_backtest(db)
    except Exception as exc:
        db.rollback()
        logger.exception("Backtesting gagal")
        raise HTTPException(500, f"Backtesting gagal: {exc}") from exc


@app.get(f"{settings.api_v1_prefix}/admin/backtesting/latest")
def latest_historical_backtest(
    x_ingest_key: str = Header(default=""),
    db: Session = Depends(get_db),
):
    """Ambil ringkasan backtest terakhir."""
    if x_ingest_key != settings.ingest_api_key:
        raise HTTPException(401, "Ingest key tidak valid")
    try:
        return get_backtest_results(db)
    except Exception as exc:
        raise HTTPException(500, f"Gagal membaca hasil backtesting: {exc}") from exc
