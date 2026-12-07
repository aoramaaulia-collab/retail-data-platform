# Retail Data Platform: Data Engineer Study Case

Pipeline data end-to-end untuk perusahaan pembiayaan ritel: data mentah Excel (transaksi, pelanggan, cabang) dimuat, dibersihkan, dan disajikan sebagai model bintang (star schema) yang siap dipakai dashboard. Arsitekturnya **Medallion (Bronze, Silver, Gold)**, dilengkapi gerbang kualitas data, monitoring, dan investigasi empat insiden produksi.

Pipeline berjalan di dua tempat dengan logika yang sama:

- **Lokal:** Python + DuckDB (SQL), dijalankan dengan `python pipeline.py` atau cron.
- **Cloud:** Google BigQuery, dijadwalkan setiap hari pukul 02.00 WIB lewat GitHub Actions.

**Hasil utama:** 12.300 baris transaksi mentah menjadi **11.747 transaksi bersih** (total amount **29.563.907.860**). Semua 9 cek kualitas lolos di lokal maupun cloud, dan setiap baris mentah bisa ditelusuri ke tujuannya: dipakai, ditolak beserta alasannya, atau dikalahkan oleh versi yang lebih baru.

Penulis: Aulia Aorama

## Tautan

| Isi | Tautan |
|---|---|
| Repository GitHub | https://github.com/aoramaaulia-collab/retail-data-platform |
| Riwayat run harian di cloud | [GitHub Actions](https://github.com/aoramaaulia-collab/retail-data-platform/actions) |
| Panduan versi BigQuery | [cloud_bigquery/SETUP_BIGQUERY.md](cloud_bigquery/SETUP_BIGQUERY.md) |
| Diagram arsitektur | [docs/architecture.png](docs/architecture.png) |
| Diagram star schema | [docs/star_schema.png](docs/star_schema.png) |
| Bukti run di BigQuery (run_log) | [docs/bukti/](docs/bukti/) |

## Daftar isi

1. [Struktur folder](#1-struktur-folder)
2. [Cara menjalankan](#2-cara-menjalankan)
3. [Arsitektur](#3-arsitektur)
4. [Temuan profiling data](#4-temuan-profiling-data-scripts01_profilingpy)
5. [Hasil pipeline](#5-hasil-pipeline)
6. [Pendekatan investigasi masalah produksi](#6-pendekatan-investigasi-masalah-produksi)
7. [Insiden 1: Incremental load](#7-insiden-1-masalah-incremental-load-scripts02_insiden1py)
8. [Insiden 2: Duplikasi akibat join](#8-insiden-2-duplikasi-akibat-join-scripts03_insiden2py)
9. [Insiden 3: Kegagalan pipeline dan schema evolution](#9-insiden-3-kegagalan-pipeline-dan-schema-evolution-scripts04_insiden3py)
10. [Insiden 4: Monitoring kesegaran data](#10-insiden-4-monitoring-kesegaran-data-scripts05_insiden4py)
11. [Skalabilitas dan optimasi](#11-skalabilitas-dan-optimasi-dari-10-ribu-ke-20-juta-baris-per-hari)
12. [Asumsi dan batasan](#12-asumsi-dan-batasan)
13. [Reproduksibilitas](#13-reproduksibilitas)

---

## 1. Struktur folder

```
retail-data-platform/
├── raw/                  data mentah (study_case.xlsx)
├── sql/
│   ├── silver/           01_customers, 02_branches, 03_transactions
│   ├── gold/             01_dimensions, 02_facts
│   └── quality/          01_dq_log, 02_checks
├── scripts/
│   ├── 01_profiling.py   eksplorasi data mentah
│   ├── 02_insiden1.py    incremental load
│   ├── 03_insiden2.py    duplikasi akibat join
│   ├── 04_insiden3.py    kegagalan pipeline dan schema evolution
│   ├── 05_insiden4.py    monitoring kesegaran data
│   └── 06_uji_pipeline.py uji incremental, late data, retry, file rusak
├── docs/                 diagram arsitektur; docs/bukti/ berisi screenshot run_log BigQuery
├── output/               ekspor CSV setelah quality gate lolos
├── pipeline.py           orkestrator: Bronze, Silver, Gold, Quality, Monitor
├── run_harian.sh         dipanggil scheduler (cron) setiap hari
├── cloud_bigquery/       versi Google BigQuery (pipeline_bq.py, sql/, SETUP_BIGQUERY.md)
├── .github/workflows/    jadwal harian di cloud (GitHub Actions)
├── logs/                 log setiap run terjadwal (dibuat otomatis)
├── warehouse.duckdb      database hasil pipeline (dibuat otomatis)
└── README.md
```

## 2. Cara menjalankan

```bash
python -m venv .venv
source .venv/bin/activate          # Windows: .venv\Scripts\activate
pip install pandas duckdb openpyxl
python pipeline.py
```

File `.py` ditulis dengan sel `# %%`, jadi juga bisa dijalankan per sel di VS Code (Interactive Window). Script insiden dijalankan **setelah** `pipeline.py`, karena membaca `warehouse.duckdb`.

Catatan DuckDB: hanya satu proses yang boleh menulis dalam satu waktu. Tutup koneksi lain (`con.close()` atau tutup Interactive Window) sebelum menjalankan ulang `pipeline.py`.

**Idempoten:** menjalankan `pipeline.py` berkali-kali dengan file yang sama menghasilkan Silver dan Gold yang identik. Bronze tidak bertambah, karena file dikenali lewat hash SHA-256 di `ops.file_registry`.

**File harian baru:** cukup letakkan file `.xlsx` baru di `raw/`. Run berikutnya hanya memuat file yang belum tercatat, lalu Silver hanya memproses ulang transaksi yang terdampak.

**Jadwal harian (cron, Mac/Linux):** jalankan `crontab -e`, lalu tambahkan baris berikut (setiap hari pukul 02.00):

```
0 2 * * * /path/ke/retail-data-platform/run_harian.sh
```

`run_harian.sh` menulis log ke `logs/pipeline.log` dan mengembalikan exit code != 0 bila ada langkah yang gagal.

**Versi BigQuery (cloud):** ikuti `cloud_bigquery/SETUP_BIGQUERY.md`, lalu:

```bash
pip install google-cloud-bigquery db-dtypes pyarrow pandas openpyxl
gcloud auth application-default login
export BQ_PROJECT=retail-data-platform-516905
python cloud_bigquery/pipeline_bq.py
```

Di GitHub, pipeline yang sama berjalan otomatis lewat **Actions → pipeline-bigquery-harian** (jadwal harian, atau tombol *Run workflow*).

## 3. Arsitektur

![Arsitektur](docs/architecture.png)

| Lapisan | Isi | Aturan |
|---|---|---|
| **Bronze** | Salinan mentah, semua kolom VARCHAR, + metadata `_row_num`, `_source_file`, `_batch_id`, `_ingested_at` | Append-only, tidak pernah diubah. Kontrak skema dicek sebelum memuat |
| **Silver** | Data bersih dan bertipe, satu baris per kunci | Dedup, validasi, flag. Baris buruk ditolak ke tabel terpisah beserta alasannya, bukan dihapus |
| **Gold** | Star schema: `fact_transactions`, `dim_customer`, `dim_branch`, `dim_date`, `agg_daily_branch` | Grain: satu baris = satu transaksi. Dimensi unik + baris UNKNOWN (key -1) |
| **Quality** | `quality.dq_log`, `quality.checks` | Gerbang: ekspor ke `output/` hanya kalau semua cek lolos |
| **Ops** | `ops.file_registry`, `ops.schema_changes` | Jejak file yang dimuat dan perubahan skema |

Model bintang di lapisan Gold (kolom dan jumlah baris sesuai hasil pipeline):

![Star schema](docs/star_schema.png)

Kenapa Medallion: data mentah selalu tersimpan utuh di Bronze, sehingga kalau aturan pembersihan salah, Silver dan Gold bisa dibangun ulang tanpa meminta ulang data ke sumber.

### 3.1 Ingestion dan alur ELT

- **Ingestion:** sistem sumber mengirim file harian ke folder `raw/` (versi cloud: folder `raw/` di repositori yang dibaca GitHub Actions). `pipeline.py` menghitung hash file; file yang hash-nya sudah tercatat di `ops.file_registry` dilewati. Kontrak skema dicek untuk semua sheet sebelum satu baris pun dimuat.
- **ELT, bukan ETL:** data dimuat **mentah** ke Bronze dulu, lalu diubah dengan SQL di dalam warehouse (Silver, Gold). Alasannya: data mentah tetap tersimpan untuk audit dan backfill, aturan transformasi tertulis di satu tempat (`sql/`), dan mesin warehouse yang mengerjakan beban berat. ETL (ubah sebelum dimuat) baru dipilih kalau data sensitif harus disamarkan sebelum menyentuh warehouse.
- **Urutan run:** Bronze (muat + kontrak) -> Silver (bersih, dedup, validasi, flag) -> Gold (dimensi, fakta, agregat) -> Quality gate -> ekspor ke `output/` hanya jika semua cek lolos.

### 3.2 Komponen operasional

| Komponen | Cara kerja | Bukti |
|---|---|---|
| Ingestion incremental per file | Semua file di `raw/` dicek, hanya yang hash-nya belum tercatat yang dimuat | `06_uji_pipeline.py` langkah 2 dan 3 |
| Kontrak skema | Kolom wajib dicek untuk semua sheet sebelum memuat; kolom baru diterima dan dicatat | `04_insiden3.py` Sel 3d, `06_uji_pipeline.py` langkah 4 |
| Silver incremental (MERGE per transaksi) | Hanya `transaction_id` dari batch yang belum diproses (`ops.silver_processed_batches`) yang dihitung ulang, dengan membandingkan semua versinya; hasil lama diganti (delete + insert) | `06_uji_pipeline.py`: hasil beberapa run incremental sama persis dengan full load |
| Transaksi atomik | Semua langkah Silver dalam satu transaksi database; gagal = rollback, batch tidak ditandai selesai, aman di-retry | Desain `pipeline.py` sel Silver 1 |
| Run log | Setiap langkah dicatat di `ops.run_log` (status, durasi, pesan error) | `06_uji_pipeline.py` kolom `status_run` |
| Alert | `ops.alerts` + run ditandai gagal (exit code ≠ 0): run gagal, quality gate gagal, freshness, volume turun > 50%, kolom baru | `06_uji_pipeline.py` kolom `alert` |
| Monitor freshness | Sel Monitor 1 di `pipeline.py`: versi ringkas aturan `05_insiden4.py` (SEHAT, ingest gagal, transform gagal, sumber) | `05_insiden4.py` Sel 4c (lima skenario) |
| Scheduler | `run_harian.sh` dipanggil cron setiap hari | Dijalankan manual dan berhasil (exit code 0) |
| Deployment cloud | `cloud_bigquery/pipeline_bq.py` di Google BigQuery + jadwal GitHub Actions (bagian 3.3) | Dijalankan di BigQuery sandbox asli dan terjadwal di GitHub Actions; hasil sama dengan DuckDB (`docs/bukti/`) |

### 3.3 Versi cloud: Google BigQuery

Pipeline yang sama juga tersedia untuk **Google BigQuery** di folder `cloud_bigquery/`:

| Komponen | Lokal (`pipeline.py`) | Cloud (`cloud_bigquery/pipeline_bq.py`) |
|---|---|---|
| Penyimpanan dan mesin SQL | DuckDB (`warehouse.duckdb`) | BigQuery: dataset `retail_bronze`, `retail_silver`, `retail_gold`, `retail_quality`, `retail_ops` |
| SQL | `sql/` | `cloud_bigquery/sql/` (dialek BigQuery: `SAFE_CAST`, `EXCEPT`, `COUNTIF`, `RANGE_BUCKET`) |
| Bronze | `INSERT BY NAME` | Load job dengan `ALLOW_FIELD_ADDITION` (kolom baru dari sumber diterima otomatis) |
| Silver incremental | `DELETE` + `INSERT` per transaksi | Tulis ulang tabel (sandbox tidak mengizinkan DML); di BigQuery berbayar diganti `MERGE` |
| Partisi | - | Fakta: `RANGE_BUCKET(date_key)` per bulan + cluster `branch_key`, `customer_key` |
| Jadwal | cron + `run_harian.sh` | GitHub Actions (`.github/workflows/pipeline_bq.yml`), setiap hari 02.00 WIB |

Cara menyiapkan: `cloud_bigquery/SETUP_BIGQUERY.md`.

**Status pengujian.** Versi BigQuery sudah dijalankan di **BigQuery sandbox sungguhan** dengan data penuh: 12.300 baris Bronze menjadi 11.747 baris Silver (253 ditolak, 300 superseded), 9/9 cek kualitas lolos, total amount 29.563.907.860, dan semua angka sama dengan versi DuckDB. Run ulang terbukti incremental: file yang sama dilewati berdasarkan hash, dan 0 transaksi diproses ulang.

**Terjadwal di cloud.** GitHub Actions (`.github/workflows/pipeline_bq.yml`) menjalankan pipeline setiap hari pukul 02.00 WIB, atau secara manual lewat *Run workflow*. Login memakai service account dengan izin minimal (BigQuery Data Editor + BigQuery Job User); kuncinya hanya tersimpan di GitHub Secrets, tidak di repo. Hasil query diambil lewat REST API (`create_bqstorage_client=False`), sehingga izin Storage Read API tidak diperlukan.

**Kegagalan ikut tercatat.** Run yang gagal tetap mencatat dirinya sebagai `FAILED` di `retail_ops.run_log` dan mencatat alert di `retail_ops.alerts`. Contoh nyata: dua run awal di GitHub gagal di langkah bronze (izin `bigquery.readsessions.create`), tercatat FAILED, lalu run berikutnya SUCCESS setelah perbaikan. Bukti di `docs/bukti/`.

Cek riwayat run di BigQuery:

```sql
SELECT run_id, step, status, started_at, finished_at
FROM `retail-data-platform-516905.retail_ops.run_log`
ORDER BY started_at DESC
LIMIT 12;
```

## 4. Temuan profiling data (`scripts/01_profiling.py`)

| Temuan | Angka | Penanganan |
|---|---|---|
| `transaction_id` dobel | 12.300 baris, 12.000 unik. 300 ID punya 2 versi (292 beda `updated_at`, 8 sama). 0 baris identik | Ambil versi `updated_at` terbaru, sisanya ke `transactions_superseded` |
| `customer_id` dobel | 7.100 baris, 7.000 unik. 100 ID punya 2 versi (email, telepon, tanggal lahir berbeda). Tidak ada `updated_at` | Asumsi: baris pertama di file = asli. Semua versi dikarantina di `customers_conflict` |
| `amount` kosong | 179 baris (172 setelah dedup) | Ditolak: `amount_null` |
| `amount` negatif | 84 baris (81 setelah dedup) | Ditolak: `amount_not_positive` |
| Customer tidak terdaftar (FK rusak) | 80 transaksi ke `C99999` | Tetap disimpan, flag + key UNKNOWN |
| Cabang tidak terdaftar | 80 transaksi ke `B999` (2 transaksi kena keduanya, total 158) | Tetap disimpan, flag + key UNKNOWN |
| Cabang inactive | 13 dari 30 cabang, menerima 43,4% transaksi | Flag `is_branch_inactive` (status bisa berubah setelah transaksi) |
| Transaksi sebelum cabang buka | 1.190 transaksi di 4 cabang | Flag `is_before_branch_open` |
| Nama cabang tidak cocok dengan kota | 27 cabang | Flag `city_mismatch` di silver.branches |
| Jeda `updated_at` setelah transaksi | Maksimal sekitar 48 jam | Dasar lookback incremental (Insiden 1) |
| Currency USD dan IDR | Median keduanya sekitar 2,5 juta, mencurigakan | Tidak dijumlahkan lintas currency; perlu konfirmasi sumber |

## 5. Hasil pipeline

**Rekonsiliasi transaksi:**

```
bronze.transactions            12.300
  - superseded (versi lama)       300
  - rejected                      253   (amount_null 172, amount_not_positive 81)
  = silver.transactions        11.747   = gold.fact_transactions
```

**Flag di Silver (transaksi tetap dipakai, tapi ditandai):** customer tidak terdaftar 76, cabang tidak terdaftar 80, cabang inactive 5.091, sebelum cabang buka 1.132, customer konflik 183.

**Quality gate (`sql/quality/02_checks.sql`), semua lolos:**

| Cek | Hasil |
|---|---|
| Rekonsiliasi Bronze = Silver + rejected + superseded | 12.300 = 12.300 |
| `transaction_id` unik di Silver | 11.747 |
| `customer_id` unik di dim_customer (termasuk UNKNOWN) | 7.001 |
| `branch_id` unik di dim_branch (termasuk UNKNOWN) | 31 |
| Baris fakta = baris Silver (tidak ada fan-out) | 11.747 |
| Total amount fakta = Silver | 29.563.907.860 |
| Total amount agregat = fakta | 29.563.907.860 |
| Tidak ada key NULL di fakta | 0 |
| Semua `date_key` ada di dim_date | 0 yatim |

---

## 6. Pendekatan investigasi masalah produksi

Keempat insiden diselidiki dengan urutan yang sama:

1. **Rumuskan gejala** dengan angka: metrik apa, berubah berapa, sejak kapan, dibanding apa.
2. **Pastikan gejalanya nyata**, bukan salah ukur: cek data parsial, duplikasi teknis, zona waktu, rekonsiliasi dengan sumber.
3. **Petakan jalur data** (sumber -> Bronze -> Silver -> Gold) dan cari di titik mana angka mulai menyimpang.
4. **Susun beberapa hipotesis bersaing**, bukan satu tebakan.
5. **Uji dengan mengubah satu hal dalam satu waktu** (simulasi di salinan data, bukan di produksi).
6. **Ukur kontribusi** setiap penyebab: apakah ukurannya cukup besar untuk menjelaskan gejala? (Contoh Insiden 2: fan-out baru 1,5%, belum menjelaskan 10x.)
7. **Perbaiki, lalu buktikan perbaikannya** dengan percobaan yang sama.
8. **Cegah**: tambahkan cek atau alert supaya masalah yang sama tertangkap sebelum sampai ke pengguna.

## 7. Insiden 1: Masalah incremental load (`scripts/02_insiden1.py`)

**Ringkasan.** Empat keluhan, dua akar masalah: (1) filter incremental memakai `transaction_date`, bukan `updated_at`, dan (2) data ditulis dengan append, bukan MERGE. Dobel setelah retry, versi usang, dan selisih total harian adalah akibat dari dua akar itu. Perbaikan: incremental berbasis `updated_at` dan MERGE (upsert); untuk sumber berupa database ditambah lookback 3 hari. Keyakinan: tinggi.

**Cara investigasi.** Simulasi pipeline harian dibandingkan dengan versi benar (`updated_at` terbesar per transaksi). Satu pengaturan diubah dalam satu waktu: kolom filter, lookback, cara tulis, retry. Fakta awal: **71,6%** baris (8.805) punya `updated_at` setelah run pukul 02.00 keesokan harinya, jadi data memang terus berubah setelah diambil.

| Desain | Filter | Lookback | Tulis | Retry | Baris | Hilang | Dobel | Usang | Selisih total |
|---|---|---|---|---|---|---|---|---|---|
| A | transaction_date | 1 | append | tidak | 3.495 | 8.536 | 31 | 115 | -20,85 M |
| A + upsert | transaction_date | 1 | upsert | tidak | 3.464 | 8.536 | 0 | 101 | -20,93 M |
| B | updated_at | 1 | append | ya | 12.323 | 0 | 323 | 60 | +791 jt |
| B tanpa retry | updated_at | 1 | append | tidak | 12.300 | 0 | 300 | 60 | +739 jt |
| B + upsert | updated_at | 1 | upsert | ya | 12.000 | 0 | 0 | 0 | 0 |
| C | updated_at | 3 | upsert | ya | 12.000 | 0 | 0 | 0 | 0 |

| Gejala | Penyebab | Bukti | Perbaikan |
|---|---|---|---|
| Transaksi hilang (8.536) | Filter `transaction_date`: perubahan setelah run tidak pernah diambil ulang | A dan A + upsert sama-sama hilang 8.536 | Filter `updated_at` + watermark |
| Baris dobel (300) | Append menempelkan setiap versi transaksi | B tanpa retry: 300 = jumlah ID berversi di profiling | MERGE pada `transaction_id`, simpan `updated_at` terbesar |
| Dobel tambahan (23) | Retry + append tidak idempoten | B 323 vs B tanpa retry 300 | Upsert (idempoten) |
| Versi usang (60) | Append mengikuti urutan baris, bukan `updated_at` | Tetap 60 tanpa retry, 0 setelah upsert | Upsert dengan syarat `updated_at` lebih baru |

**Keputusan desain: hybrid.** Harian incremental (`updated_at`, lookback 3 hari, MERGE), ditambah rekonsiliasi atau full reload berkala.

**Sudah dipasang di `pipeline.py`:** sumber studi kasus ini mengirim **file**, jadi incremental diterapkan per file dan per transaksi: file baru saja yang dimuat, dan Silver hanya memproses ulang `transaction_id` yang muncul di batch baru dengan membandingkan semua versinya (versi `updated_at` terbaru menang). Ini menangani update yang datang terlambat di file berikutnya, dan retry tidak menghasilkan dobel. Dibuktikan di `scripts/06_uji_pipeline.py`: 50 update telat menang, retry tidak mengubah apa pun, dan hasil beberapa run incremental sama persis dengan full load dari nol. Lookback berbasis `updated_at` (tabel di bawah) dipakai bila sumber berupa database yang diekstrak per jendela waktu. Lookback 3 hari adalah nilai awal konservatif (perubahan teramati paling lama sekitar 48 jam). Catatan jujur: pada 12.000 baris, full load pun masih ringan dan pasti benar; incremental dipilih untuk data yang terus membesar.

**Penanganan late-arriving data dan retry (poin 5 PDF):**

| Kasus | Penanganan |
|---|---|
| Transaksi diperbarui setelah run (status berubah, nilai dikoreksi) | Filter `updated_at > watermark - lookback`, bukan `transaction_date`. Watermark = `updated_at` terbesar yang sudah dimuat |
| Data terlambat masuk ke sumber | Lookback 3 hari: setiap run mengambil ulang 3 hari terakhir. Data yang telat tetap tertangkap di run berikutnya |
| Data lebih tua dari jendela lookback | Rekonsiliasi atau full reload berkala (mis. mingguan) sebagai jaring pengaman |
| Data diambil lebih dari sekali (karena lookback) | MERGE pada `transaction_id`: update hanya jika `updated_at` baru lebih besar, insert jika belum ada |
| Retry setelah run gagal | Aman karena MERGE idempoten: run yang diulang menghasilkan tabel yang sama. Watermark baru disimpan **setelah** load sukses, jadi run gagal tidak memajukan watermark |
| Laporan harian yang angkanya masih bisa berubah | Usulan: tandai periode 3 hari terakhir sebagai "sementara" di laporan |

```sql
-- Pola MERGE (sketsa, belum dijalankan terhadap produksi)
MERGE INTO silver.transactions t
USING staging_hari_ini s ON t.transaction_id = s.transaction_id
WHEN MATCHED AND s.updated_at > t.updated_at THEN UPDATE SET ...
WHEN NOT MATCHED THEN INSERT ...;
```

**Batasan.** Simulasi menganggap perubahan langsung terlihat di sumber pada jam `updated_at`-nya, sehingga lookback 1 dan 3 hari memberi hasil sama. Lookback melindungi dari data yang terlambat masuk, yang tidak dimodelkan di sini. Di produksi: ukur `_ingested_at - updated_at` lalu sesuaikan.

## 8. Insiden 2: Duplikasi akibat join (`scripts/03_insiden2.py`)

**Ringkasan.** Kunci `customer_id` di tabel master tidak unik, sehingga join transaksi ke customer menjadi many-to-many (fan-out). Kenaikan sekitar 10x konsisten dengan tabel master yang dimuat ulang harian secara append. Keyakinan: tinggi untuk fan-out, sedang untuk skala 10x (tanpa log run).

| Join (data mentah) | Baris | Rasio |
|---|---|---|
| Transaksi Bronze | 12.300 | 1,00x |
| LEFT JOIN customers | 12.489 | 1,02x |
| INNER JOIN customers | 12.409 | 1,01x |
| LEFT JOIN branches | 12.300 | 1,00x |
| INNER JOIN branches | 12.220 | 0,99x |

**Bukti fan-out:** transaksi yang kuncinya muncul 0x di master (80) tetap 1 baris, 1x (12.031) tetap 1 baris, 2x (189) menjadi 378 baris. **80 + 12.031 + 378 = 12.489**, cocok persis. Kelebihannya 189 (bukan 100) karena 100 customer dobel memiliki 189 transaksi. Total amount ikut naik sekitar 431 juta.

**Efek tersembunyi:** INNER JOIN = 12.300 + 189 (fan-out) - 80 (customer tidak terdaftar dibuang) = 12.409. Selisih bersih terlihat kecil (+109), padahal ada 189 baris palsu **dan** 80 transaksi hilang.

**Uji skala 10x** (master di-append N kali lalu di-join):

| N muat ulang | 1 | 2 | 5 | 10 |
|---|---|---|---|---|
| Baris setelah join | 12.489 | 24.898 | 62.125 | 124.170 |
| Rasio | 1,02x | 2,02x | 5,05x | 10,10x |

Status: konsisten dengan hipotesis, belum terbukti. Data yang bisa memastikan: jumlah baris master per `_batch_id` dan riwayat run.

**Peran temuan "branch tidak aktif" dan "FK tidak valid":** keduanya tidak menambah baris, tetapi bisa **mengurangi** baris secara diam-diam. Join dengan filter `branch_status = 'ACTIVE'` akan membuang **5.091 transaksi Silver (43,3%)** yang terjadi di cabang yang kini inactive. INNER JOIN membuang transaksi dengan FK tidak terdaftar (80 per tabel di data mentah). Ditambah fan-out, efek naik dan turun bisa saling menutupi sehingga angka dashboard tidak konsisten. Karena itu status cabang disimpan sebagai **atribut/flag**, bukan dipakai sebagai syarat join.

**Pendekatan debugging:** (1) bandingkan jumlah baris dan total sebelum/sesudah setiap join, (2) cek keunikan kunci di sisi "satu", (3) hitung transaksi per jumlah kemunculan kunci di master sampai angkanya cocok persis, (4) telusuri satu contoh transaksi yang tergandakan, (5) uji hipotesis skala dengan simulasi.

**Perbaikan (sudah di pipeline):** Silver membaca batch master terakhir saja dan menyisakan satu baris per kunci; Gold memakai LEFT JOIN + baris UNKNOWN (key -1); quality check memastikan baris fakta = baris Silver (11.747 = 11.747).
**Pencegahan:** cek keunikan kunci dimensi dan jumlah baris sebelum/sesudah join di setiap run.

## 9. Insiden 3: Kegagalan pipeline dan schema evolution (`scripts/04_insiden3.py`)

**Ringkasan.** Tanpa kontrak skema, pipeline menolak kolom tambahan yang aman, tetapi diam-diam menerima file yang kehilangan kolom wajib, sehingga Silver kosong tanpa error. Perbaikan: kontrak skema di Bronze. Keyakinan: tinggi.

Percobaan dijalankan di salinan warehouse (database asli tidak disentuh):

| Perubahan dari sumber | Tanpa kontrak | Dengan kontrak |
|---|---|---|
| Kontrol (file sama, urutan beda) | Berhasil, Silver 11.747 | Berhasil, Silver 11.747 |
| Kolom baru `loyalty_points` | **Gagal** (Binder Error) | **Diterima**, dicatat di `ops.schema_changes`, Silver 11.747 |
| `amount` diganti `amount_idr` | Gagal, pesan menyebut kolom asing | Berhenti: "kolom WAJIB hilang: ['amount']" |
| `amount` hilang | **"Berhasil", Silver = 0** | **Berhenti**, data lama aman |

**Rantai penyebab kasus kolom hilang:** `INSERT ... BY NAME` mengisi `amount` dengan NULL. Silver memilih versi terbaru per transaksi; karena `updated_at` sama, batch baru menang lewat `_ingested_at`. Akibatnya 12.300 baris lama menjadi superseded, 12.000 baris baru ditolak `amount_null`, dan **0 lolos**. Data yang benar tidak dihapus, tetapi dikalahkan oleh data rusak yang datang belakangan.

**Langkah investigasi:**
1. Baca pesan error dan langkah yang gagal (Bronze, Silver, atau Gold).
2. Bandingkan kolom file baru dengan kontrak dan dengan kolom tabel Bronze: kolom apa yang bertambah, hilang, atau berganti nama.
3. Cek catatan rilis sistem sumber dan hubungi pemiliknya untuk memastikan perubahan itu disengaja.
4. Tentukan sejak batch mana masalah mulai (`_batch_id`, `_ingested_at`) dan apakah ada data rusak yang sudah terlanjur masuk.
5. Ukur dampak ke hilir: jumlah baris Silver/Gold dibanding run sebelumnya.

**Kenapa alert terlambat, dan perbaikannya (sudah dipasang):** pada desain lama, kegagalan baru diketahui saat pengguna melihat dashboard, karena (a) tidak ada alert saat run gagal, (b) kasus "berhasil tapi kosong" tidak memicu error sama sekali, dan (c) tidak ada pemeriksaan jumlah baris. Perbaikan: alert langsung saat run atau quality gate gagal, alert saat kolom baru tercatat di `ops.schema_changes`, alert jika jumlah baris batch turun jauh dari biasanya, dan alert freshness (bagian 10) di setiap run. Usulan untuk produksi: cek freshness dijalankan oleh jadwal terpisah, supaya tetap berjalan walau pipeline mati.

**Kontrak skema (`pipeline.py`, sel Bronze 2b + Bronze 3):**
- Kolom wajib transactions: `transaction_id`, `customer_id`, `branch_id`, `transaction_date`, `amount`, `currency`, `transaction_status`, `updated_at`. Customers: `customer_id`. Branches: `branch_id`, `branch_status`, `opening_date`.
- Semua sheet dicek **sebelum** memuat apa pun, jadi tidak ada muatan setengah jadi.
- Breaking change: berhenti dengan pesan yang menyebut kolom yang hilang.
- Additive change: `ALTER TABLE ADD COLUMN`, dicatat. Silver memilih kolom secara eksplisit, jadi kolom baru tidak merusak hilir.

**Pemulihan** jika data rusak sudah terlanjur masuk: hapus batch rusak dari Bronze (`DELETE ... WHERE _batch_id = ...`), lalu jalankan ulang Silver dan Gold.
**Pencegahan:** data contract dengan tim sumber (pemberitahuan sebelum rilis), alert saat run gagal dan saat kolom baru terdeteksi, cek jumlah baris Silver dibanding run sebelumnya.

## 10. Insiden 4: Monitoring kesegaran data (`scripts/05_insiden4.py`)

**Ringkasan.** "Dashboard basi" adalah gejala yang sama untuk beberapa penyebab berbeda. Satu metrik di ujung (umur data Gold) hanya memberi tahu **ada** masalah, bukan **di mana**. Solusinya: sinyal di setiap titik jalur data dan aturan diagnosis berurutan.

**1) Cara memonitor.** Ukur di setiap titik, setiap run **dan** lewat jadwal terpisah (supaya monitoring tetap jalan walau pipeline mati):

```
file tiba di raw  ->  file dimuat (ops.file_registry)  ->  data terbaru Bronze  ->  data terbaru Gold
```

Usulan untuk laporan/dashboard pengguna: tampilkan "data per tanggal ..." agar pengguna langsung tahu kalau data basi.

**Sudah dipasang:** sel Monitor 1 di `pipeline.py` menjalankan aturan diagnosis ini setiap run dan menulis hasilnya ke `ops.alerts`, dalam versi ringkas: dua kasus sumber (SOURCE DELAY dan data tidak bertambah) digabung jadi satu WARNING, karena waktu tiba file belum dicatat di pipeline. Kelima diagnosis lengkap diuji di `scripts/05_insiden4.py`. Karena dataset studi kasus statis (data terakhir Juni 2026), waktu acuan disimulasikan 6 jam setelah data terakhir; di produksi diganti `datetime.now()`. Di produksi, cek freshness sebaiknya juga dijalankan oleh jadwal terpisah, supaya tetap berjalan walau pipeline tidak jalan sama sekali.

**2) Metrik dan alert** (ambang awal, disesuaikan setelah ada data operasional):

| Metrik | Sudah dipasang di `pipeline.py` | Usulan untuk produksi | Penerima |
|---|---|---|---|
| Umur data Gold | > 24 jam memicu diagnosis di bawah | > 48 jam CRITICAL | Data engineer + pemilik dashboard |
| File tiba tapi belum dimuat | CRITICAL | Ambang > 1 jam | Data engineer |
| Bronze lebih baru dari Gold | CRITICAL | Ambang > 1 jam; umur Silver dicek terpisah supaya langsung tahu macet di Silver atau Gold | Data engineer |
| Run gagal / quality gate gagal | CRITICAL, langsung | - | Data engineer |
| Jumlah baris batch vs biasanya | WARNING jika turun > 50% dari median batch sebelumnya | - | Data engineer |
| File sumber belum tiba | Belum (waktu tiba file belum dicatat) | > jadwal + 2 jam | Tim sumber |
| Cek freshness terjadwal terpisah | Belum (cek berjalan di dalam pipeline) | Jadwal sendiri, tetap jalan walau pipeline mati | Data engineer |

**3) Membedakan source delay vs pipeline failure** (diuji dengan 5 skenario, 5 diagnosis berbeda):

| Kondisi | Diagnosis | Tindakan |
|---|---|---|
| Data Gold masih dalam SLA | SEHAT | - |
| File tidak tiba | **SOURCE DELAY** | Hubungi tim sumber |
| File tiba, belum masuk Bronze | **PIPELINE GAGAL (ingest)** | Cek log Bronze, kontrak skema |
| Bronze lebih baru dari Gold | **PIPELINE GAGAL (transform)** | Cek SQL Silver/Gold, quality gate |
| File tiba dan dimuat, isinya data lama | **SUMBER: data tidak bertambah** | Tanya sumber (ekstrak salah tanggal) |

**4) Usulan SLA/SLO** (nilai awal untuk disepakati dengan pengguna bisnis):

| Jenis | Target | Diukur dari |
|---|---|---|
| **SLA ke pengguna:** data dashboard hari H-1 tersedia | Pukul 07.00 setiap hari kerja | Umur data Gold |
| **SLO freshness** | 99% hari dalam sebulan memenuhi SLA (maks. sekitar 1 hari terlewat per bulan) | Riwayat umur Gold harian |
| **SLO keberhasilan run** | >= 99% run sukses tanpa intervensi manual | Log run |
| **SLO kualitas** | 100% run yang dipublikasikan lolos quality gate | `quality.checks` |
| **Waktu pemulihan** | Insiden critical ditangani < 4 jam kerja sejak alert | Catatan insiden |
| **Kesepakatan dengan sumber** | File harian tiba sebelum pukul 02.00 | Waktu file tiba |

SLA adalah janji ke pengguna; SLO adalah target internal yang lebih ketat supaya SLA aman. SLA bergantung pada kesepakatan sumber: jika file tiba terlambat, usulannya laporan pengguna menampilkan status "menunggu data sumber", bukan angka lama tanpa keterangan.

**Batasan.** Skenario disimulasikan. Waktu tiba diambil dari waktu modifikasi file, yang berubah kalau file disalin; di produksi waktu tiba sebaiknya dicatat saat file diterima.

---

## 11. Skalabilitas dan optimasi (dari ~10 ribu ke >20 juta baris per hari)

**1) Desain ulang arsitektur.** Lapisan Medallion tetap sama, mesinnya yang berganti:

| Komponen | Sekarang | Skala besar |
|---|---|---|
| Penyimpanan file | Folder `raw/`, Excel | Object storage (GCS/S3), format **Parquet** terkompresi, terpartisi per tanggal |
| Warehouse | DuckDB lokal dan BigQuery sandbox (logika sama) | BigQuery berbayar, supaya bisa memakai MERGE dan partisi harian |
| Transformasi | SQL dijalankan dari Python | SQL yang sama dikelola dengan **dbt** (dependensi, test, dokumentasi) |
| Orkestrasi | cron lokal dan GitHub Actions harian 02.00 WIB, tanpa retry per langkah | **Airflow/Composer**: jadwal, dependensi, retry, SLA |
| Load | File baru saja (hash), Silver hanya memproses ulang transaksi di batch baru | **Incremental MERGE + lookback** (Insiden 1), hanya partisi yang berubah |
| Sumber | File harian | CDC atau ekstrak incremental berbasis `updated_at` |

**2) Strategi partisi.** Sudah dipasang di BigQuery: `gold.fact_transactions` dipartisi per bulan (`RANGE_BUCKET` pada `date_key`) dan di-cluster per `branch_key`, `customer_key`. Untuk skala besar: fakta transaksi dipartisi per **`transaction_date` (harian)** dan di-cluster per `branch_id`, `customer_id`. Query dashboard hampir selalu memfilter tanggal, jadi hanya partisi yang relevan dibaca. Wajibkan filter partisi (`require_partition_filter`) agar tidak ada query yang tidak sengaja membaca seluruh tabel. Bronze dipartisi per `_ingested_at` (tanggal muat). MERGE dibatasi ke partisi dalam jendela lookback, bukan seluruh tabel.

**3) Optimasi performa ETL.**
- Proses hanya data baru/berubah (incremental), bukan full reload harian.
- Format kolumnar (Parquet) dan baca kolom yang dipakai saja (hindari `SELECT *`).
- Dedup dan filter **sebelum** join, dan join hanya ke dimensi yang sudah unik.
- Tabel agregat (`agg_daily_branch`) atau materialized view untuk dashboard, supaya dashboard tidak memindai fakta mentah.
- Dimensi kecil di-broadcast saat join besar.

**4) Kapan Spark, kapan SQL.**

| Pakai SQL di warehouse | Pakai Spark |
|---|---|
| Transformasi relasional: filter, join, agregasi, MERGE | Logika yang sulit di SQL (parsing kompleks, ML, pemrosesan teks) |
| Data sudah ada di warehouse | Data mentah sangat besar di object storage yang perlu diolah sebelum masuk warehouse |
| Tim lebih kuat di SQL, ingin biaya operasional rendah | Streaming atau pemrosesan near real-time |

Untuk 20 juta baris per hari dengan transformasi relasional, **SQL di warehouse cloud masih cukup** dan lebih sederhana dirawat. Spark dipertimbangkan kalau muncul kebutuhan di kolom kanan.

**5) Mengurangi bottleneck.** Ukur dulu durasi per langkah (log run), baru optimasi langkah terlambat. Penyebab umum: join tanpa kunci unik (fan-out), data skew (satu cabang sangat besar), full scan tanpa filter partisi, dan pemrosesan berurutan yang sebenarnya bisa paralel (mis. per partisi tanggal saat backfill).

**6) Retry dan recovery.**
- Setiap langkah **idempoten**: file dikenali lewat hash, load memakai MERGE atau tulis ulang partisi, bukan append buta.
- Retry otomatis dengan jeda bertahap (backoff) **hanya** untuk kegagalan sementara (jaringan, kuota). Kegagalan data (kontrak skema, quality gate) tidak di-retry, tetapi langsung alert.
- Watermark disimpan setelah load sukses, sehingga run gagal bisa diulang dari titik yang sama.
- Bronze tidak pernah diubah, jadi recovery = jalankan ulang Silver/Gold untuk partisi terdampak (backfill), dengan paralelisme terbatas.
- Satu run aktif dalam satu waktu untuk satu tabel, supaya dua run tidak saling menimpa.

**7) Hemat biaya di cloud.** Partisi + clustering (bayar per data yang dibaca), filter partisi wajib, pilih kolom, tabel agregat untuk dashboard, siklus hidup penyimpanan (Bronze lama dipindah ke kelas penyimpanan murah), batas biaya dan alert anggaran, dan cek biaya query (dry run) sebelum query besar dijalankan.

**8) Perbaikan agar siap produksi.**
- Run log dan alert sudah ada (`ops.run_log`, `ops.alerts`); di produksi perlu disambungkan ke kanal komunikasi tim dan dipantau on-call (rekomendasi).
- Cron diganti orkestrator (Airflow/Composer) dengan SLA, dependensi, dan retry otomatis untuk kegagalan sementara.
- dbt test (unique, not_null, relationships, accepted_values, freshness) di setiap run.
- CI/CD: perubahan SQL diuji di lingkungan staging sebelum produksi.
- Data contract tertulis dengan tim sumber.
- Keamanan dan privasi: akses minimal, tanpa kredensial di kode, kolom pribadi (email, telepon, tanggal lahir) disamarkan sesuai UU PDP.
- Dokumentasi lineage dan pemilik setiap tabel.

## 12. Asumsi dan batasan

- **Customer dobel:** tidak ada `updated_at` di customers, jadi baris pertama di file dianggap asli. Ini asumsi, bukan fakta; semua versi disimpan di `silver.customers_conflict` untuk dicek pemilik data.
- **Transaksi dengan `updated_at` sama:** pemecah seri memakai `_ingested_at` lalu `_row_num` (8 transaksi).
- **Cabang inactive dan transaksi sebelum cabang buka** ditandai, tidak ditolak, karena status cabang bisa berubah setelah transaksi terjadi dan tanggal buka bisa salah input. Perlu konfirmasi bisnis.
- **Currency:** USD dan IDR punya sebaran nilai mirip (median sekitar 2,5 juta), kemungkinan USD sebenarnya IDR yang salah label. Agregat dipisah per currency sampai dikonfirmasi.
- **Waktu acuan freshness** di sel Monitor 1 disimulasikan karena dataset statis.
- **Zona waktu:** semua waktu di kedua versi (run_log, alerts, batch, file_registry) memakai UTC. Run awal sebelum 6 Desember 2026 sekitar 15.00 WIB masih memakai jam lokal (WIB) di `run_id` dan `batch_id`, jadi urutkan run memakai `started_at`, bukan `run_id`.
- **BigQuery sandbox:** tanpa DML, jadi Silver incremental menulis ulang tabel; di BigQuery berbayar diganti `MERGE`. Tabel sandbox kedaluwarsa setelah 60 hari.
- **Simulasi insiden** memakai data yang sama dan asumsi yang dijelaskan di setiap script; hasilnya membuktikan mekanisme, bukan kejadian nyata di produksi.
- **Ambang monitoring** adalah nilai awal konservatif, bukan hasil pengukuran.

## 13. Reproduksibilitas

- Sumber: `raw/study_case.xlsx` (sheet transactions, customers, branches).
- Stack lokal: Python 3.13, pandas, DuckDB, openpyxl.
- Stack cloud: Google BigQuery (lokasi asia-southeast2), google-cloud-bigquery, GitHub Actions.
- Aturan transformasi: seluruhnya di `sql/` (satu tempat untuk setiap definisi).
- Menjalankan ulang dari nol: hapus `warehouse.duckdb`, lalu `python pipeline.py`.