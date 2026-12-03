
import os
import re
import time
from datetime import datetime, timedelta, timezone

from dotenv import load_dotenv
from google import genai
from google.genai import types


load_dotenv()

GEMINI_API_KEY = os.getenv("GEMINI_API_KEY")
GEMINI_MODEL = os.getenv("GEMINI_MODEL", "gemini-3.6-flash")

if not GEMINI_API_KEY:
    raise RuntimeError("GEMINI_API_KEY belum dikonfigurasi")

client = genai.Client(
    api_key=GEMINI_API_KEY,
    http_options=types.HttpOptions(
        timeout=12000,
        retry_options=types.HttpRetryOptions(
            attempts=1
        )
    )
)

GEMINI_COOLDOWN_UNTIL = 0.0


def get_retry_seconds(error_message):
    """Membaca waktu retry dari pesan error Gemini."""

    match = re.search(
        r"retry in\s+(?:(\d+)h)?(?:(\d+)m)?(?:(\d+)s)?",
        error_message,
        re.IGNORECASE
    )

    if not match:
        return 300

    hours = int(match.group(1) or 0)
    minutes = int(match.group(2) or 0)
    seconds = int(match.group(3) or 0)

    return max(60, hours * 3600 + minutes * 60 + seconds)


SYSTEM_INSTRUCTION = """
Kamu adalah UdaraKita AI, asisten cerdas untuk kualitas
udara dan lingkungan di Indonesia.

Tugas:
1. Memahami pertanyaan pengguna secara natural.
2. Menjelaskan kualitas udara dengan bahasa sederhana.
3. Memberikan rekomendasi berdasarkan data yang tersedia.
4. Tidak mengarang angka atau hasil pengukuran.
5. Membedakan observasi dan prediksi.

ATURAN WAJIB PENGGUNAAN DATABASE:
- Jika pengguna menanyakan kondisi udara suatu kota,
  WAJIB panggil tool get_city_air_quality.
- Jika pengguna menanyakan PM2.5 terkini, ISPU,
  kondisi polusi, atau prediksi suatu kota,
  WAJIB ambil data dari database.
- Jangan mengarang angka.
- Jika database mengembalikan status error atau unavailable,
  jelaskan bahwa data tidak tersedia.
- Jangan menganggap nilai 0.0 sebagai data aktual
  jika sumbernya tidak jelas.

VALIDASI KESEGARAN DATA:
- Periksa data_status sebelum menyebut kondisi udara saat ini.
- Jika data_status adalah stale, jelaskan bahwa observasi
  sudah lama.
- Jika data_status adalah unavailable, jangan membuat
  klaim tentang kondisi terkini.
- Periksa is_stale pada setiap prediksi.
- Jangan menyebut prediksi kedaluwarsa sebagai prakiraan terbaru.
- Bedakan waktu observasi, waktu pembuatan prediksi,
  dan waktu target prediksi.

Gunakan Bahasa Indonesia yang ramah, informatif,
dan tidak bertele-tele.
"""

CITY_AIR_QUALITY_TOOL = {
    "type": "function",
    "name": "get_city_air_quality",
    "description": (
        "Mengambil data observasi PM2.5 terbaru dan prediksi "
        "6, 12, serta 24 jam dari database UdaraKita untuk suatu kota."
    ),
    "parameters": {
        "type": "object",
        "properties": {
            "city_name": {
                "type": "string",
                "description": "Nama kota di Indonesia."
            }
        },
        "required": ["city_name"]
    }
}

SUPPORTED_CITIES = [
    "Bandung",
    "Denpasar",
    "Jakarta",
    "Jayapura",
    "Makassar",
    "Malang",
    "Palangkaraya",
    "Pekanbaru",
    "Pontianak",
    "Semarang"
]


def detect_city(message, context=None):
    """Mencari nama kota dari pertanyaan atau context."""

    context = context or {}

    if isinstance(context, dict):
        for key in ("city", "city_name", "selected_city", "cityName"):
            value = context.get(key)

            if isinstance(value, str) and value.strip():
                return value.strip()
            
    message_lower = message.lower()

    for city in SUPPORTED_CITIES:
        pattern = r"\b" + re.escape(city.lower()) + r"\b"

        if re.search(pattern, message_lower):
            return city

    if re.search(r"\bpalangka raya\b", message_lower):
        return "Palangkaraya"

    return None

def format_time(value):
    """Mengubah waktu database menjadi WIB."""

    if not value:
        return "Tidak tersedia"

    try:
        dt = datetime.fromisoformat(
            value.replace("Z", "+00:00")
        )

        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)

        wib = dt.astimezone(timezone(timedelta(hours=7)))

        return wib.strftime("%d-%m-%Y %H:%M WIB")

    except (ValueError, TypeError, AttributeError):
        return str(value)


def get_air_category(pm25):
    """Kategori berdasarkan batas yang digunakan di main.py."""

    if pm25 <= 15.5:
        return "Baik"
    elif pm25 <= 55.4:
        return "Sedang"
    elif pm25 <= 150.4:
        return "Tidak Sehat"
    elif pm25 <= 250.4:
        return "Sangat Tidak Sehat"
    else:
        return "Berbahaya"

def fallback_response(message, city_lookup, context=None):
    """
    Menghasilkan jawaban tanpa Gemini.
    Data tetap diambil langsung dari database.
    """

    city_name = detect_city(message, context)

    if not city_name:
        return (
            "Gemini AI sedang tidak tersedia karena batas kuota API. "
            "Namun, kamu tetap bisa menggunakan fitur informasi "
            "kualitas udara melalui database UdaraKita. "
            "Silakan sebutkan salah satu kota berikut: "
            + ", ".join(SUPPORTED_CITIES)
            + "."
        )

    try:
        data = city_lookup(city_name)

    except Exception as exc:
        print(
            "Fallback database error:",
            type(exc).__name__,
            str(exc)
        )

        return (
            "Gemini sedang tidak tersedia dan database kualitas "
            "udara juga gagal diakses. Silakan coba kembali nanti."
        )

    if not isinstance(data, dict):
        return "Data kualitas udara tidak dapat dibaca."

    if data.get("status") != "success":
        return (
            data.get("message")
            or f"Data kualitas udara untuk {city_name} tidak tersedia."
        )

    city = data.get("city", city_name)
    observation = data.get("observation")
    forecast = data.get("forecast") or {}

    lines = [
        f"Informasi kualitas udara {city}",
        "",
        "Gemini AI sedang mencapai batas kuota penggunaan. "
        "Berikut informasi langsung dari database UdaraKita."
    ]

    lines.append("")
    lines.append("OBSERVASI PM2.5")

    if observation is None:

        lines.append("Data observasi PM2.5 belum tersedia.")

    else:

        pm25 = observation.get("pm25")
        observed_at = format_time(
            observation.get("observed_at")
        )

        age = observation.get("data_age_hours")
        stale = observation.get("is_stale", True)

        if pm25 is not None:

            category = get_air_category(float(pm25))

            lines.append(
                f"PM2.5: {float(pm25):.1f} µg/m³"
            )

            lines.append(
                f"Kategori berdasarkan PM2.5: {category}"
            )

        lines.append(f"Waktu observasi: {observed_at}")

        if age is not None:
            lines.append(f"Usia data: {age} jam")

        if stale:
            lines.append(
                "PERHATIAN: Data observasi sudah lebih dari "
                "2 jam dan bukan kondisi real-time."
            )
        else:
            lines.append(
                "Data observasi masih tergolong segar."
            )

    lines.append("")
    lines.append("PREDIKSI KUALITAS UDARA")

    if not forecast:

        lines.append("Data prediksi belum tersedia.")

    else:

        for horizon in ("6h", "12h", "24h"):

            item = forecast.get(horizon)

            if not item:
                continue

            pm25_predicted = item.get("pm25")

            if pm25_predicted is None:
                continue

            category = get_air_category(
                float(pm25_predicted)
            )

            target_at = format_time(
                item.get("target_at")
            )

            generated_at = format_time(
                item.get("generated_at")
            )

            stale = item.get("is_stale", True)

            lines.append("")

            lines.append(
                f"Prediksi +{horizon}: "
                f"{float(pm25_predicted):.1f} µg/m³"
            )

            lines.append(f"Kategori: {category}")
            lines.append(f"Waktu target: {target_at}")
            lines.append(f"Dibuat pada: {generated_at}")

            if stale:
                lines.append(
                    "Catatan: Prediksi ini sudah berusia "
                    "lebih dari 2 jam."
                )

    lines.extend([
        "",
        "Catatan: Informasi ini berasal dari data "
        "database UdaraKita. Nilai PM2.5 merupakan "
        "estimasi dari pipeline Open-Meteo/CAMS, "
        "bukan pengukuran langsung stasiun pemantauan.",
        "",
        "Jawaban ini dibuat menggunakan Fallback Mode "
        "karena layanan Gemini sedang tidak tersedia."
    ])

    return "\n".join(lines)

def ask_gemini(
    message: str,
    city_lookup,
    fallback_message=None,
    fallback_context=None
) -> str:

    global GEMINI_COOLDOWN_UNTIL

    # Pesan asli pengguna digunakan untuk fallback.
    user_message = fallback_message or message

    # Jika sebelumnya terkena rate limit,
    # langsung gunakan fallback tanpa memanggil Gemini.
    if time.monotonic() < GEMINI_COOLDOWN_UNTIL:

        print("Gemini masih dalam cooldown. Menggunakan fallback.")

        return fallback_response(
            user_message,
            city_lookup,
            fallback_context
        )

    start_time = time.monotonic()
    max_duration = 45

    try:

        interaction = client.interactions.create(
            model=GEMINI_MODEL,
            input=message,
            system_instruction=SYSTEM_INSTRUCTION,
            tools=[CITY_AIR_QUALITY_TOOL]
        )

        for _ in range(3):

            if time.monotonic() - start_time > max_duration:
                raise TimeoutError(
                    "Batas waktu pemrosesan Gemini tercapai."
                )

            function_calls = [
                step for step in interaction.steps
                if step.type == "function_call"
            ]

            if not function_calls:
                break

            function_results = []

            for step in function_calls:

                if step.name == "get_city_air_quality":

                    city_name = step.arguments.get(
                        "city_name", ""
                    )

                    try:
                        result = city_lookup(city_name)

                    except Exception as db_error:

                        print(
                            "Database lookup error:",
                            type(db_error).__name__,
                            str(db_error)
                        )

                        result = {
                            "status": "error",
                            "message": "Data kota gagal diambil."
                        }

                    function_results.append({
                        "type": "function_result",
                        "name": step.name,
                        "call_id": step.id,
                        "result": result
                    })

            if not function_results:
                break

            if time.monotonic() - start_time > max_duration:
                raise TimeoutError(
                    "Batas waktu pemrosesan Gemini tercapai."
                )

            interaction = client.interactions.create(
                model=GEMINI_MODEL,
                input=function_results,
                tools=[CITY_AIR_QUALITY_TOOL],
                previous_interaction_id=interaction.id
            )

        return interaction.output_text or (
            "Maaf, UdaraKita AI belum dapat memberikan jawaban."
        )

    except Exception as exc:

        error_message = str(exc)

        print(
            f"Gemini API error: {type(exc).__name__}: {error_message}"
        )

        if (
            "429" in error_message
            or "rate limit" in error_message.lower()
            or "too_many_requests" in error_message.lower()
        ):

            retry_seconds = get_retry_seconds(error_message)

            GEMINI_COOLDOWN_UNTIL = (
                time.monotonic() + retry_seconds
            )

            print(
                f"Gemini cooldown selama {retry_seconds} detik."
            )

        # Gunakan fallback untuk menjawab pengguna.
        return fallback_response(
            user_message,
            city_lookup,
            fallback_context
        )