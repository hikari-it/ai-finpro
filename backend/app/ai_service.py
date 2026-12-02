import os
import time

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
- Jangan menggunakan angka PM2.5 dari konteks frontend
  sebagai pengganti data database.
- Jika database mengembalikan status error atau unavailable,
  jelaskan bahwa data tidak tersedia.
- Jangan pernah menganggap nilai 0.0 sebagai data aktual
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
                "description": (
                    "Nama kota di Indonesia, misalnya Malang atau Jakarta."
                )
            }
        },
        "required": ["city_name"]
    }
}

def ask_gemini(message: str, city_lookup) -> str:

    start_time = time.monotonic()
    max_duration = 45

    try:

        if time.monotonic() - start_time > max_duration:
            raise TimeoutError("Batas waktu pemrosesan Gemini tercapai.")

        interaction = client.interactions.create(
            model=GEMINI_MODEL,
            input=message,
            system_instruction=SYSTEM_INSTRUCTION,
            tools=[CITY_AIR_QUALITY_TOOL]
        )

        for _ in range(3):

            if time.monotonic() - start_time > max_duration:
                raise TimeoutError("Batas waktu pemrosesan Gemini tercapai.")


            function_calls = [
                step for step in interaction.steps
                if step.type == "function_call"
            ]

            if not function_calls:
                break

            function_results = []

            for step in function_calls:

                if step.name == "get_city_air_quality":

                    city_name = step.arguments.get("city_name", "")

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
                raise TimeoutError("Batas waktu pemrosesan Gemini tercapai.")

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

        print(
            f"Gemini API error: {type(exc).__name__}: {exc}"
        )

        return (
            "Maaf, layanan UdaraKita AI sedang mengalami gangguan "
            "atau kapasitas permintaan sedang penuh. "
            "Silakan coba kembali beberapa saat lagi. "
            "Data kualitas udara tetap dapat dilihat melalui dashboard."
        )