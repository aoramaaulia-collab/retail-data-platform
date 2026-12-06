# Menjalankan pipeline di Google BigQuery (cloud)

Versi cloud memakai logika yang sama dengan `pipeline.py` (DuckDB lokal): Bronze, Silver incremental, Gold, quality gate, run log, alert, dan monitor freshness. Bedanya, data disimpan dan diolah di **BigQuery**.

## 0. Unggah proyek ke GitHub

GitHub dipakai untuk dua hal: tempat kode yang dikumpulkan ke penguji (cukup kirim link), dan menjalankan pipeline otomatis setiap hari di cloud (GitHub Actions, langkah 6).

1. Buat akun di https://github.com (kalau belum punya).
2. Klik **New repository**, beri nama `retail-data-platform`. Pilih **Private** karena berisi data studi kasus dari perusahaan; nanti penguji diundang lewat **Settings > Collaborators**. Jangan centang "Add a README" (kita sudah punya).
3. Di terminal VS Code, dari folder proyek:

```bash
git init
git add .
git status                 # pastikan .venv, warehouse.duckdb, output/ TIDAK ikut (diatur .gitignore)
git commit -m "Retail data platform: pipeline lokal + BigQuery"
git branch -M main
git remote add origin https://github.com/USERNAME_KAMU/retail-data-platform.git
git push -u origin main
```

Saat `git push` pertama, GitHub akan meminta login di browser.

## 1. Buat project dan aktifkan BigQuery sandbox (gratis, tanpa kartu kredit)

1. Buka https://console.cloud.google.com/ dan masuk dengan akun Google.
2. Klik pemilih project di atas, lalu **New Project**. Beri nama, misalnya `retail-data-platform`. Catat **Project ID**-nya (misalnya `retail-data-platform-123456`).
3. Buka https://console.cloud.google.com/bigquery dan pilih project tadi. Sandbox aktif otomatis.

## 2. Install alat di laptop

```bash
# Google Cloud CLI (Mac, dengan Homebrew)
brew install --cask google-cloud-sdk

# Library Python (di dalam .venv proyek)
pip install google-cloud-bigquery db-dtypes pyarrow pandas openpyxl
```

## 3. Login sekali

```bash
gcloud auth application-default login
gcloud config set project PROJECT_ID_KAMU
```

Login ini menyimpan kredensial di laptopmu sendiri. **Jangan** menaruh password atau file kunci di dalam kode atau mengirimkannya ke siapa pun.

## 4. Jalankan

```bash
export BQ_PROJECT=PROJECT_ID_KAMU
python cloud_bigquery/pipeline_bq.py
```

Tanpa `BQ_PROJECT`, kode memakai Project ID bawaan di `pipeline_bq.py` (`retail-data-platform-516905`). File ini juga bisa dijalankan per sel di VS Code.

Run kedua dengan file yang sama membuktikan incremental: file dilewati berdasarkan hash, dan `Transaksi yang diproses ulang di run ini: 0`.

Hasilnya muncul di BigQuery console sebagai dataset `retail_bronze`, `retail_silver`, `retail_gold`, `retail_quality`, dan `retail_ops`.

## 5. Penyesuaian karena batasan sandbox

| Batasan sandbox | Penyesuaian di kode |
|---|---|
| Tidak boleh DML (`INSERT`, `DELETE`, `MERGE`) dan streaming | Baris ditambahkan lewat **load job**. "MERGE" di Silver dilakukan dengan menulis ulang tabel: baris lama yang tidak terdampak + hasil baru (`CREATE OR REPLACE TABLE ... AS SELECT`) |
| Tabel dan partisi kedaluwarsa setelah 60 hari | Fakta dipartisi dengan `RANGE_BUCKET` pada `date_key` (per bulan), bukan partisi waktu, karena partisi waktu untuk data Juni 2026 akan langsung kedaluwarsa. Tabel dibuat ulang setiap run |
| Kuota 1 TB query dan 10 GB penyimpanan per bulan | Jauh di atas kebutuhan data ini (sekitar 12 ribu baris) |

Di BigQuery berbayar: ganti penulisan ulang tabel dengan satu pernyataan `MERGE`, dan partisi fakta dengan `PARTITION BY DATE(transaction_date)`.

## 6. Jadwal harian di cloud dengan GitHub Actions

Dengan ini pipeline berjalan otomatis setiap hari di server GitHub, laptop boleh mati.

1. Di Google Cloud: **IAM & Admin > Service Accounts > Create**. Beri peran **BigQuery Data Editor** dan **BigQuery Job User**. Buat kunci JSON.
2. Di repository GitHub proyek: **Settings > Secrets and variables > Actions**, tambahkan:
   - `GCP_SA_KEY`: isi seluruh file kunci JSON
   - `BQ_PROJECT`: Project ID
   - `ALERT_WEBHOOK_URL` (opsional): URL webhook Slack/Teams untuk alert
3. **Hapus file kunci JSON dari laptop** (termasuk dari Trash) setelah disimpan di Secrets. File itu tidak diperlukan lagi.
4. File `.github/workflows/pipeline_bq.yml` sudah ada di repository. Jadwalnya setiap hari pukul 02.00 WIB (`cron: "0 19 * * *"` dalam UTC). Untuk menjalankan manual: tab **Actions** > **pipeline-bigquery-harian** > **Run workflow**.
5. Hasil: buka run terbaru > job **run** > langkah **Jalankan pipeline**. Riwayat semua run juga tersimpan di BigQuery:

```sql
SELECT run_id, step, status, started_at, finished_at
FROM `PROJECT_ID_KAMU.retail_ops.run_log`
ORDER BY started_at DESC;
```

**Aturan keamanan:**
- File kunci JSON **tidak boleh** di-commit, dikirim lewat chat, atau disimpan di folder proyek. `.gitignore` sudah memblokir pola nama file kunci, tapi tetap simpan kunci hanya di GitHub Secrets.
- Kalau kunci pernah tersebar, segera **hapus kunci itu** di IAM & Admin > Service Accounts > tab Keys, buat kunci baru, lalu perbarui secret `GCP_SA_KEY`.
- Service account hanya diberi dua peran di atas (prinsip izin minimal).

## 7. Masalah yang pernah terjadi dan solusinya

| Gejala | Penyebab | Solusi |
|---|---|---|
| Langkah login gagal: `credentials_json` kosong | Secret `GCP_SA_KEY` belum dibuat atau namanya salah | Buat secret dengan nama persis `GCP_SA_KEY` |
| `403 ... bigquery.readsessions.create` | Library mengambil hasil query lewat Storage Read API, yang butuh izin tambahan | `to_dataframe(create_bqstorage_client=False)` di fungsi `query()`, sehingga hasil diambil lewat REST dan cukup dua peran di atas |
| Run masih gagal setelah kode diperbaiki | Yang ditekan **Re-run jobs**, yang selalu memakai commit lama | Pastikan sudah `git push`, lalu pakai **Run workflow** (cek hash commit di halaman run) |
| Urutan `run_id` kacau antara laptop dan GitHub | `run_id` memakai jam mesin (WIB di laptop, UTC di GitHub) | Sudah diperbaiki: `run_id` dan `batch_id` memakai UTC. Urutkan run dengan `started_at` |