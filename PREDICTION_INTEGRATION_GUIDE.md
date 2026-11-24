# Integrasi model prediksi UdaraKita

## Yang ditambahkan
- `backend/app/prediction_service.py`: load model sekali saat API start, menyusun fitur sesuai notebook preprocessing, menjalankan model 6h/12h/24h, dan menyimpan hasil ke `prediction_runs` + `predictions` dalam satu run.
- `backend/app/models/`: tiga artifact model dan `metadata.json`.
- `POST /api/v1/admin/predictions/run`: menjalankan prediksi manual; wajib header `X-Ingest-Key`.
- `backend/app/main.py`: versi yang sudah dikirim user (`main(2).py`) dengan endpoint prediksi tambahan. Collector, scheduler, riwayat collector, ingestion, chat, dan dashboard dipertahankan.

## Instalasi di project Windows
1. Backup folder project lokal terlebih dahulu.
2. Salin folder `backend/app/models/` dan file `backend/app/prediction_service.py` ke lokasi yang sama di project lokal.
3. Ganti `backend/app/main.py` dengan file `main.py` dari paket ini (versi yang sudah dipatch).
4. Tambahkan dependency dari `requirements.txt` ke environment backend. Untuk model artifact, gunakan scikit-learn 1.6.1.

```powershell
cd backend
.\.venv\Scripts\Activate.ps1
pip install -r requirements.txt
```

Jika requirements project lokal memiliki dependency tambahan, jangan hapus; cukup install paket yang belum ada atau gabungkan daftar dependency.

## Menjalankan
Jalankan API seperti biasa:
```powershell
uvicorn app.main:app --reload
```

Lalu jalankan prediksi dengan PowerShell (ganti nilai key dengan `INGEST_API_KEY` dari `.env`):
```powershell
$headers = @{ "X-Ingest-Key" = "ISI_INGEST_API_KEY" }
Invoke-RestMethod -Method Post -Uri "http://127.0.0.1:8000/api/v1/admin/predictions/run" -Headers $headers
```

Respons sukses berisi `run_id`, `cities_predicted`, `prediction_records`, dan `skipped_cities`. Maksimum 30 baris prediksi (10 kota x 3 horizon) untuk satu run.

## Syarat data
- Tiap kota memerlukan setidaknya 25 timestamp gabungan PM2.5 + weather.
- 25 timestamp harus berjarak tepat satu jam, termasuk timestamp paling baru.
- Kota yang datanya kurang/tidak berurutan dilewati dan dicantumkan di `skipped_cities`.
- Model memakai jam UTC sebagaimana notebook membaca `observed_at` dengan `utc=True`.
- Cuaca yang digunakan adalah cuaca pada waktu observasi terakhir, bukan prakiraan cuaca pada waktu target.
- PM2.5 Open-Meteo Air Quality adalah estimasi model CAMS, bukan pengukuran stasiun ground-truth.

## Catatan operasional
- Prediksi belum dijadwalkan otomatis. Jalankan endpoint manual dulu untuk validasi sebelum menambah scheduler prediksi.
- Endpoint dilindungi `X-Ingest-Key`, sama seperti endpoint admin/ingestion.
- Model 6h menggunakan baseline PM2.5 + weather; model 12h dan 24h menggunakan hasil tuning. Semua horizon disimpan dalam satu `prediction_run` agar query dashboard existing tetap cocok.
- Jangan mengirim atau membagikan file `.env`.
