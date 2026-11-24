# UdaraKita – integrasi awal

## Arsitektur
Frontend HTML → FastAPI (`/api/v1`) → PostgreSQL (`udarakita_db`). Notebook/model berjalan terpisah; hasil inference dikirim ke API, bukan menjalankan notebook setiap page load.

## 1. Database via pgAdmin 4
1. Buat database baru bernama `udarakita_db`.
2. Pilih database → Query Tool.
3. Buka dan jalankan `database/schema.sql` (F5).
4. SQL membuat tabel serta metadata 10 kota dan sumber data. Tidak ada angka PM2.5 dummy yang dimasukkan ke tabel observasi.

## 2. Backend (Windows / VS Code)
Masuk ke folder `backend`, lalu:
```powershell
python -m venv .venv
.venv\Scripts\Activate.ps1
pip install -r requirements.txt
copy .env.example .env
```
Edit `.env`: isi password PostgreSQL pada `DATABASE_URL`, ganti `INGEST_API_KEY`, dan sesuaikan `CORS_ORIGINS` dengan alamat Live Server.
Jalankan:
```powershell
uvicorn app.main:app --reload
```
Cek `http://127.0.0.1:8000/health`, `/docs`, dan `/api/v1/health/db`.

## 3. Frontend
Buka `frontend/UdaraKita.html` menggunakan VS Code Live Server (jangan `file://`). HTML tetap mempertahankan UI asli dan kini memanggil `/dashboard/cities`, `/chat`, dan `/health/recommendations`. Jika belum ada data valid di database, frontend memberi label dan memakai data ilustrasi lokal.

## 4. Kirim prediksi dari notebook
Endpoint `POST /api/v1/ingest/observations` dan `POST /api/v1/ingest/predictions` menerima header `X-Ingest-Key` sesuai `.env`. Observasi harus berasal dari sumber yang terdaftar (misalnya `openaq` atau `open_meteo_air`) dan disimpan terpisah dari prediksi. Contoh record:
```json
{"city_code":"malang","horizon_hours":6,"pm25":18.2,"target_at":"2026-11-23T11:00:00Z"}
```
Kirim observasi PM2.5 aktual ke endpoint observations, lalu kirim tiga record prediksi per kota untuk horizon 6, 12, dan 24 jam. Lihat helper `ml/publish_to_api.py` untuk pengiriman prediksi. Endpoint dashboard hanya mengeluarkan kota yang memiliki observasi PM2.5 aktual dan ketiga horizon prediksi.

## 5. Kolektor data Open-Meteo untuk 10 kota
Kolektor pertama mengambil data per jam dari Open-Meteo Air Quality (CAMS) dan Open-Meteo Weather untuk seluruh kota aktif yang terdaftar di database. Kolektor hanya menyimpan timestamp sampai waktu sekarang; jam prakiraan di masa depan tidak dimasukkan ke tabel observasi.

Pastikan backend masih berjalan di terminal pertama. Buka terminal PowerShell kedua dari folder utama `udarakita_integration`, lalu jalankan:
```powershell
# Jika requirements baru saja diperbarui, pasang dependensi tambahan
.\backend\.venv\Scripts\python.exe -m pip install -r .\backend\requirements.txt

# Gunakan nilai INGEST_API_KEY yang sama persis dengan file backend/.env
$env:UDARAKITA_INGEST_KEY = "ISI_DENGAN_INGEST_API_KEY_DARI_ENV"

# Ambil dua hari data historis terakhir untuk semua kota aktif
.\backend\.venv\Scripts\python.exe .\collector\collect_open_meteo.py --past-days 2
```
Untuk mengambil hingga 90 hari (bergantung ketersediaan dan batas API), ubah `--past-days 2` menjadi `--past-days 30` atau nilai lain maksimal 90. Jalankan ulang kapan pun untuk memperbarui data; upsert berdasarkan kota, sumber, dan timestamp mencegah duplikasi.

Setelah selesai, cek jumlah data di pgAdmin:
```sql
SELECT ds.code AS source, COUNT(*) AS total_records,
       MIN(a.observed_at) AS earliest, MAX(a.observed_at) AS latest
FROM air_quality_observations a
JOIN data_sources ds ON ds.id = a.source_id
GROUP BY ds.code ORDER BY ds.code;

SELECT ds.code AS source, COUNT(*) AS total_records,
       MIN(w.observed_at) AS earliest, MAX(w.observed_at) AS latest
FROM weather_observations w
JOIN data_sources ds ON ds.id = w.source_id
GROUP BY ds.code ORDER BY ds.code;
```

## 6. Catatan penting
- Kolektor tahap pertama baru mencakup Open-Meteo Air Quality dan Open-Meteo Weather. OpenAQ, BMKG, dan NASA FIRMS akan dibuat sebagai konektor terpisah setelah pipeline pertama tervalidasi.
- `air_quality_observations` menyimpan seri historis CAMS/Open-Meteo dengan provenance yang jelas. Karena sumbernya model, jangan disamakan dengan pengukuran stasiun.
- Kolektor ini mengambil data terbaru untuk pembaruan operasional; untuk dataset training multi-tahun, lakukan historical backfill terpisah dan pertahankan split waktu agar tidak terjadi leakage.
- Chatbot dan rekomendasi kesehatan saat ini baseline berbasis aturan, bukan LLM atau diagnosis medis.
- Sebelum deployment publik: HTTPS, autentikasi yang lebih kuat, rate limiting, secret management, validasi data, logging, dan worker terjadwal.
