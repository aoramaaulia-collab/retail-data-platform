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

Keempat insiden saya selidiki dengan cara yang sama. Prinsipnya sederhana: jangan langsung menebak penyebab, buktikan dulu dengan data.

1. **Rumuskan gejalanya dengan angka.** Bukan "datanya aneh", tetapi "jumlah baris naik dari 12.300 ke 12.489 sejak run tanggal sekian".
2. **Pastikan gejalanya nyata.** Bisa jadi yang salah cara mengukurnya: data belum lengkap, zona waktu berbeda, atau baris dobel teknis.
3. **Telusuri jalurnya.** Ikuti data dari sumber ke Bronze, Silver, lalu Gold, dan cari di titik mana angkanya mulai menyimpang.
4. **Siapkan beberapa dugaan sekaligus**, bukan satu tebakan. Insiden produksi sering punya lebih dari satu penyebab.
5. **Uji satu hal dalam satu waktu** di salinan data, bukan di produksi. Kalau dua hal diubah sekaligus, tidak ketahuan mana yang berpengaruh.
6. **Ukur seberapa besar setiap penyebab.** Penyebab yang benar tapi kecil belum tentu menjelaskan gejalanya. Contohnya di Insiden 2: duplikasi pelanggan hanya menambah 1,5%, padahal keluhannya naik 10 kali.
7. **Perbaiki, lalu buktikan perbaikannya** dengan percobaan yang sama.
8. **Pasang pencegahan**: cek atau alert yang menangkap masalah serupa sebelum sampai ke pengguna.

## 7. Insiden 1: Masalah incremental load (`scripts/02_insiden1.py`)

**Singkatnya:** ada empat keluhan, tetapi akar masalahnya hanya dua. Pipeline memantau kolom tanggal yang salah, dan data baru ditempel (append), bukan diperbarui. Keluhan lainnya adalah akibat dari dua hal itu. Keyakinan: tinggi, karena setiap penyebab terbukti lewat percobaan.

### Yang terjadi

Pengguna bisnis menemukan transaksi yang hilang, baris dobel setelah pipeline diulang, total harian yang berbeda dengan sumber, dan transaksi yang datang terlambat. Satu fakta dari data menjelaskan kenapa masalah ini muncul: **71,6% transaksi (8.805 baris) masih berubah setelah pipeline mengambilnya** keesokan harinya pukul 02.00. Status bisa berubah, nilai bisa dikoreksi. Jadi pipeline harus bisa menangkap perubahan, bukan hanya transaksi baru.

### 1. Kemungkinan akar masalah

| Keluhan | Akar masalah | Bukti dari percobaan |
|---|---|---|
| Transaksi hilang | **Akar 1:** pipeline memantau `transaction_date`, bukan `updated_at`. Transaksi lama yang baru diubah tidak pernah diambil lagi | 8.536 transaksi tidak masuk laporan |
| Dobel setelah retry | **Akar 2:** data ditempel (append), bukan diperbarui (MERGE). Setiap versi dan setiap run ulang menambah baris | 323 baris dobel: 300 dari perubahan, 23 dari satu kali retry |
| Data telat | Gabungan akar 1 dan 2: perubahan telat tidak diambil lagi, atau ditempel tanpa membandingkan `updated_at` sehingga versi lama bisa menang | 60 transaksi tersimpan dengan versi lama, jadi 0 setelah MERGE |
| Total harian beda | Bukan masalah baru, tetapi akibat dua akar di atas | Yang hilang mengurangi total (-20,85 M), yang dobel menambahnya (+791 jt) |

### 2. Cara menyelidiki

Saya menyimulasikan pipeline harian dengan enam versi pengaturan, lalu membandingkan hasilnya dengan jawaban yang benar (versi `updated_at` terbaru untuk setiap transaksi). Setiap versi hanya berbeda satu pengaturan, supaya jelas pengaturan mana yang menimbulkan masalah.

| Versi | Kolom yang dipantau | Jendela | Cara menulis | Diulang? | Baris | Hilang | Dobel | Versi lama | Selisih total |
|---|---|---|---|---|---|---|---|---|---|
| A | transaction_date | 1 hari | append | tidak | 3.495 | 8.536 | 31 | 115 | -20,85 M |
| A + upsert | transaction_date | 1 hari | upsert | tidak | 3.464 | 8.536 | 0 | 101 | -20,93 M |
| B | updated_at | 1 hari | append | ya | 12.323 | 0 | 323 | 60 | +791 jt |
| B tanpa retry | updated_at | 1 hari | append | tidak | 12.300 | 0 | 300 | 60 | +739 jt |
| B + upsert | updated_at | 1 hari | upsert | ya | 12.000 | 0 | 0 | 0 | 0 |
| C | updated_at | 3 hari | upsert | ya | 12.000 | 0 | 0 | 0 | 0 |

Cara membaca tabel ini: versi A dan A + upsert sama-sama kehilangan 8.536 transaksi, jadi yang salah adalah kolom yang dipantau, bukan cara menulisnya. Versi B tanpa retry menghasilkan tepat 300 dobel, sama dengan jumlah transaksi yang punya dua versi di data mentah. Hanya versi yang memantau `updated_at` dan memperbarui data (B + upsert dan C) yang bersih dari semua masalah.

### 3. Desain ulang pipeline

Perubahannya ada dua, sesuai dua akar masalah:

- **Pantau perubahan, bukan tanggal transaksi.** Pipeline mengambil data berdasarkan `updated_at`, dan menyimpan titik terakhir yang sudah dimuat (watermark).
- **Perbarui, jangan tempel.** Data disimpan dengan MERGE pada `transaction_id`. Kalau transaksinya sudah ada dan versi barunya lebih baru, baris lama diperbarui. Kalau belum ada, ditambahkan.

```sql
-- Pola MERGE (sketsa, belum dijalankan terhadap produksi)
MERGE INTO silver.transactions t
USING staging_hari_ini s ON t.transaction_id = s.transaction_id
WHEN MATCHED AND s.updated_at > t.updated_at THEN UPDATE SET ...
WHEN NOT MATCHED THEN INSERT ...;
```

**Yang sudah dipasang di `pipeline.py`:** sumber di studi kasus ini mengirim file, jadi incremental-nya bekerja per file. Pipeline hanya memuat file yang belum pernah dimuat (dikenali lewat hash), lalu Silver hanya menghitung ulang transaksi yang muncul di file baru, dan versi `updated_at` terbaru yang menang. Ini sudah diuji di `scripts/06_uji_pipeline.py`: 50 update yang datang terlambat tetap masuk, retry tidak mengubah apa pun, dan hasil beberapa run incremental sama persis dengan full load dari nol.

### 4. Pilihan pendekatan: hybrid

| Pendekatan | Kelebihan | Kekurangan |
|---|---|---|
| Full load | Selalu benar | Berat dan lambat saat data terus membesar |
| Incremental | Cepat dan hemat | Bisa melewatkan data kalau ada yang salah |
| **Hybrid (pilihan saya)** | Incremental setiap hari, ditambah pencocokan ulang penuh secara berkala sebagai jaring pengaman | Perlu dua jadwal |

Saya memilih hybrid karena keduanya saling melengkapi: incremental menjaga proses harian tetap cepat, dan pencocokan berkala menangkap apa pun yang terlewat. Terus terang, untuk 12.000 baris full load pun masih ringan. Incremental dipilih untuk data yang akan terus tumbuh.

### 5. Data yang datang terlambat dan retry

| Situasi | Cara menanganinya |
|---|---|
| Transaksi berubah setelah diambil | Ambil berdasarkan `updated_at`, bukan `transaction_date` |
| Data terlambat masuk ke sumber (kalau sumbernya database) | Usulan: setiap run melihat ulang 3 hari ke belakang. Angka 3 hari dipilih karena perubahan paling lama teramati sekitar 48 jam |
| Data lebih tua dari jendela itu | Pencocokan ulang penuh secara berkala, misalnya mingguan |
| Data yang sama terambil dua kali | Tidak masalah, karena MERGE hanya memperbarui kalau versinya lebih baru |
| Run gagal lalu diulang | Aman. Hasilnya tetap sama, dan watermark baru disimpan setelah run berhasil, jadi run yang gagal tidak memajukannya |
| Angka beberapa hari terakhir masih bisa berubah | Usulan: tandai sebagai "sementara" di laporan |

**Batasan:** simulasi ini menganggap perubahan langsung terlihat di sumber, sehingga jendela 1 dan 3 hari memberi hasil yang sama. Di produksi, selisih antara `_ingested_at` dan `updated_at` perlu diukur dulu sebelum menetapkan jendelanya.

## 8. Insiden 2: Duplikasi akibat join (`scripts/03_insiden2.py`)

**Singkatnya:** satu pelanggan tercatat dua kali di tabel pelanggan, sehingga setiap transaksinya ikut tergandakan saat digabung. Keyakinan: tinggi untuk penyebab ini. Untuk kenaikan sampai 10 kali, keyakinannya sedang, karena belum ada log run yang bisa memastikannya.

### Yang terjadi

Setelah deployment, volume laporan naik hampir 10 kali, angka dashboard tidak konsisten, dan muncul transaksi dobel. Investigasi awal menemukan tiga hal: `customer_id` dobel, cabang yang tidak aktif, dan transaksi dengan rujukan (foreign key) yang tidak valid.

### 1. Kemungkinan penyebab

**Pelanggan dobel menggandakan transaksi.** Ada 100 pelanggan yang tercatat dua kali. Saat transaksi digabung (join) ke tabel pelanggan, setiap transaksi milik mereka ikut muncul dua kali. Hasilnya, 189 transaksi tergandakan dan totalnya naik sekitar 431 juta.

| Join pada data mentah | Baris | Rasio |
|---|---|---|
| Transaksi Bronze | 12.300 | 1,00x |
| LEFT JOIN customers | 12.489 | 1,02x |
| INNER JOIN customers | 12.409 | 1,01x |
| LEFT JOIN branches | 12.300 | 1,00x |
| INNER JOIN branches | 12.220 | 0,99x |

**Lalu dari mana kenaikan 10 kali?** Duplikasi 100 pelanggan hanya menambah 1,02 kali. Dugaan saya, tabel pelanggan dimuat ulang setiap hari dengan cara ditempel. Setelah 10 hari, setiap pelanggan muncul 10 kali, dan setiap transaksi ikut jadi 10 baris. Simulasinya cocok:

| Tabel pelanggan ditempel | 1 kali | 2 kali | 5 kali | 10 kali |
|---|---|---|---|---|
| Baris setelah join | 12.489 | 24.898 | 62.125 | 124.170 |
| Rasio | 1,02x | 2,02x | 5,05x | 10,10x |

Status dugaan ini: cocok dengan simulasi, tetapi belum terbukti. Untuk memastikannya, saya perlu melihat jumlah baris tabel pelanggan per batch dan riwayat run.

**Cabang tidak aktif dan rujukan rusak justru mengurangi baris.** Kalau join diberi syarat hanya cabang aktif, 5.091 transaksi (43,3%) di cabang yang sekarang tutup ikut terbuang. INNER JOIN juga membuang transaksi yang rujukannya tidak terdaftar (80 per tabel di data mentah). Karena ada yang menambah dan ada yang mengurangi, selisihnya bisa saling menutupi. Contohnya, INNER JOIN ke pelanggan hanya terlihat naik 109 baris (12.300 + 189 - 80 = 12.409), padahal di dalamnya ada 189 baris palsu dan 80 transaksi hilang. Inilah sebabnya angka dashboard terasa tidak konsisten.

### 2. Cara debugging

Saya menghitung berapa kali setiap pelanggan muncul di tabel pelanggan, lalu mengelompokkan transaksinya. Transaksi dengan pelanggan yang muncul 0 kali (80) tetap 1 baris, yang muncul 1 kali (12.031) tetap 1 baris, dan yang muncul 2 kali (189) menjadi 378 baris. Jumlahnya **80 + 12.031 + 378 = 12.489**, cocok persis dengan hasil join. Kalau angkanya cocok persis seperti ini, penyebabnya sudah pasti.

Langkah lengkapnya:
1. Bandingkan jumlah baris dan total uang sebelum dan sesudah setiap join.
2. Cek apakah kunci di tabel pelanggan dan cabang benar-benar unik.
3. Hitung transaksi per jumlah kemunculan kunci, sampai angkanya cocok persis.
4. Telusuri satu contoh transaksi yang tergandakan.
5. Uji dugaan skala 10 kali dengan simulasi.

### 3. Perbaikan (sudah dipasang di pipeline)

- **Data pelanggan dibuat unik dulu sebelum digabung.** Silver hanya membaca batch terakhir dan menyisakan satu baris per pelanggan. Versi yang bertentangan disimpan di tabel terpisah untuk dicek pemilik data.
- **Rujukan rusak tidak dibuang.** Gold memakai LEFT JOIN, dan transaksi yang rujukannya tidak terdaftar diarahkan ke baris UNKNOWN (key -1), jadi uangnya tetap terhitung.
- **Status cabang jadi keterangan, bukan syarat join.** Transaksi di cabang yang sekarang tutup tetap dihitung dan diberi tanda.

Hasilnya, jumlah baris fakta di Gold sama persis dengan Silver: 11.747 = 11.747.

### 4. Pencegahan

Di setiap run, pipeline mengecek keunikan kunci di tabel dimensi, jumlah baris sebelum dan sesudah join, dan total uang. Kalau ada yang tidak cocok, data tidak dipublikasikan.

## 9. Insiden 3: Kegagalan pipeline dan schema evolution (`scripts/04_insiden3.py`)

**Singkatnya:** tanpa pengecekan kolom, pipeline justru menolak perubahan yang aman, tetapi diam-diam menerima perubahan yang berbahaya. Perbaikannya adalah memeriksa kolom file sebelum dimuat. Keyakinan: tinggi.

### Yang terjadi

Setelah sistem sumber merilis pembaruan, kolom di file berubah dan pipeline gagal. Untuk memahami risikonya, saya mencoba tiga jenis perubahan kolom pada salinan warehouse, masing-masing tanpa dan dengan pengecekan kolom:

| Perubahan dari sumber | Tanpa pengecekan | Dengan pengecekan |
|---|---|---|
| Hanya urutan kolom yang berubah (kontrol) | Berhasil, Silver 11.747 | Berhasil, Silver 11.747 |
| Kolom baru `loyalty_points` | **Gagal** | **Diterima** dan dicatat, Silver 11.747 |
| `amount` ganti nama jadi `amount_idr` | Gagal, pesan error membingungkan | Berhenti dengan pesan jelas: kolom wajib `amount` hilang |
| `amount` hilang | **Tampak "berhasil", tapi Silver 0 baris** | **Berhenti**, data lama aman |

Kasus terakhir paling berbahaya karena tidak ada error sama sekali. Kolom `amount` yang hilang terisi kosong. Karena file itu datang paling akhir, versinya dianggap terbaru dan mengalahkan data lama. Akibatnya 12.300 baris lama tergeser, 12.000 baris baru ditolak karena amount kosong, dan **tidak ada satu baris pun yang lolos**. Data yang benar tidak terhapus, tetapi dikalahkan oleh data rusak yang datang belakangan.

### 1. Langkah investigasi

1. Baca pesan error dan cari langkah yang gagal: Bronze, Silver, atau Gold.
2. Bandingkan kolom file baru dengan daftar kolom wajib: apa yang bertambah, hilang, atau berganti nama.
3. Cek catatan rilis sistem sumber dan tanyakan ke pemiliknya apakah perubahan itu disengaja.
4. Cari sejak kiriman mana masalahnya mulai (`_batch_id`, `_ingested_at`), dan apakah ada data rusak yang sudah terlanjur masuk.
5. Ukur dampaknya: bandingkan jumlah baris Silver dan Gold dengan run sebelumnya.

### 2. Pemulihan

Kalau data rusak sudah terlanjur masuk, kiriman itu dihapus dari Bronze (`DELETE ... WHERE _batch_id = ...`), aturan kolomnya diperbaiki, lalu Silver dan Gold dibangun ulang. Ini aman karena Bronze tidak pernah mengubah data lama.

### 3. Perbaikan monitoring dan alerting

Alert terlambat karena tiga hal: run yang gagal tidak memicu alert, kasus "berhasil tapi kosong" tidak memunculkan error sama sekali, dan tidak ada yang memeriksa jumlah baris. Akibatnya, masalah baru ketahuan saat pengguna melihat dashboard.

Yang sudah dipasang sekarang: alert langsung saat run atau quality gate gagal, alert saat ada kolom baru, alert kalau jumlah baris turun jauh dari biasanya, dan cek kesegaran data (bagian 10) di setiap run. Usulan untuk produksi: cek kesegaran dijalankan oleh jadwal terpisah, supaya tetap berjalan walau pipeline mati.

### 4. Desain untuk schema evolution

Sebelum memuat apa pun, pipeline mencocokkan kolom file dengan daftar kolom wajib (sudah dipasang di `pipeline.py`, sel Bronze 2b dan Bronze 3):

- **Kolom wajib:** transactions (`transaction_id`, `customer_id`, `branch_id`, `transaction_date`, `amount`, `currency`, `transaction_status`, `updated_at`), customers (`customer_id`), branches (`branch_id`, `branch_status`, `opening_date`).
- **Kolom wajib hilang:** pipeline berhenti dengan pesan yang menyebut kolom mana yang hilang.
- **Ada kolom baru:** diterima, ditambahkan ke tabel Bronze, dan dicatat. Silver hanya memilih kolom yang dibutuhkan, jadi kolom baru tidak merusak tahap berikutnya.
- **Semua sheet dicek dulu sebelum satu baris pun dimuat**, jadi tidak ada data yang masuk setengah jalan.

Pencegahan jangka panjang: buat kesepakatan tertulis (data contract) dengan tim sumber, supaya perubahan kolom diberitahukan sebelum rilis.

## 10. Insiden 4: Monitoring kesegaran data (`scripts/05_insiden4.py`)

**Singkatnya:** "dashboard tidak diperbarui" adalah gejala yang sama untuk beberapa penyebab yang berbeda. Kalau yang dipantau hanya umur data di ujung, kita hanya tahu ada masalah, tetapi tidak tahu di mana. Karena itu jalur datanya dipantau di beberapa titik.

### Yang terjadi

Pengguna bisnis menemukan dashboard tidak berubah selama 2 hari, dan pengguna yang lebih dulu sadar, bukan tim data.

### 1. Cara memonitor kesegaran data

Di setiap run, umur data Gold dibandingkan dengan SLA 24 jam. Kalau lewat, pipeline melacak di titik mana datanya tertahan:

```
file di folder raw  ->  data di Bronze  ->  data di Gold
```

Silver dan Gold dibangun dalam satu run secara berurutan. Jadi kalau Bronze sudah baru tetapi Gold belum, run log langsung menunjukkan langkah mana yang gagal.

Yang sudah dipasang di `pipeline.py` (sel Monitor 1) adalah versi ringkas dari aturan di `scripts/05_insiden4.py`. Dua kasus di sisi sumber (file tidak datang, atau datang tapi isinya data lama) digabung jadi satu WARNING, karena pipeline belum mencatat jam file tiba. Karena data studi kasus statis (data terakhir Juni 2026), waktu acuannya disimulasikan 6 jam setelah data terakhir. Di produksi diganti waktu sekarang.

Usulan untuk dashboard: tampilkan tulisan "data per tanggal ...", supaya pengguna langsung tahu kalau datanya basi.

### 2. Metrik dan alert

Ambang di bawah adalah nilai awal. Angkanya disesuaikan setelah ada data operasional.

| Yang dipantau | Sudah dipasang | Usulan untuk produksi | Penerima |
|---|---|---|---|
| Umur data Gold | Lebih dari 24 jam memicu pelacakan | Lebih dari 48 jam: CRITICAL | Data engineer dan pemilik dashboard |
| File sudah datang tapi belum dimuat | CRITICAL | Ambang lebih dari 1 jam | Data engineer |
| Bronze lebih baru dari Gold | CRITICAL | Ambang lebih dari 1 jam, dan umur Silver dicek terpisah supaya langsung tahu macetnya di Silver atau Gold | Data engineer |
| Run gagal atau quality gate gagal | CRITICAL, langsung | - | Data engineer |
| Jumlah baris turun drastis | WARNING kalau turun lebih dari 50% dari median batch sebelumnya | - | Data engineer |
| File dari sumber belum datang | Belum, karena jam tiba file belum dicatat | Lebih dari 2 jam lewat jadwal | Tim sumber |
| Cek kesegaran terjadwal sendiri | Belum, cek masih berjalan di dalam pipeline | Jadwal sendiri, tetap jalan walau pipeline mati | Data engineer |

### 3. Membedakan sumber yang telat dan pipeline yang gagal

Kuncinya: lihat di titik mana datanya tertahan. Aturan lengkapnya saya uji dengan 5 skenario, dan setiap skenario menghasilkan diagnosis yang berbeda:

| Kondisi | Diagnosis | Yang dilakukan |
|---|---|---|
| Data Gold masih di bawah 24 jam | SEHAT | - |
| File dari sumber tidak datang | **Sumber telat** | Hubungi tim sumber |
| File datang tapi belum masuk Bronze | **Pipeline gagal saat memuat** | Cek log Bronze dan pengecekan kolom |
| Bronze sudah baru tapi Gold belum | **Pipeline gagal saat mengolah** | Cek SQL Silver dan Gold, dan quality gate |
| File datang dan dimuat, tapi isinya data lama | **Sumber mengirim data lama** | Tanyakan ke sumber, mungkin salah tanggal ekstrak |

### 4. Usulan SLA dan SLO

SLA adalah janji ke pengguna. SLO adalah target internal tim data yang lebih ketat, supaya janji itu aman.

| Jenis | Target | Diukur dari |
|---|---|---|
| **SLA ke pengguna** | Data kemarin sudah ada di dashboard pukul 07.00 setiap hari kerja | Umur data Gold |
| SLO ketepatan waktu | 99% hari dalam sebulan tepat waktu (paling banyak sekitar 1 hari terlewat) | Riwayat umur data Gold |
| SLO keberhasilan run | Minimal 99% run berhasil tanpa perbaikan manual | Run log |
| SLO kualitas | 100% data yang terbit lolos quality gate | `quality.checks` |
| Waktu pemulihan | Insiden critical ditangani kurang dari 4 jam kerja sejak alert | Catatan insiden |
| Kesepakatan dengan sumber | File harian tiba sebelum pukul 02.00 | Jam file tiba |

SLA ini bergantung pada sumber. Kalau file dari sumber terlambat, usulannya dashboard menampilkan "menunggu data sumber", bukan diam-diam menampilkan angka lama.

**Batasan:** skenario di atas disimulasikan. Jam tiba file diambil dari waktu modifikasi file, yang ikut berubah kalau file disalin. Di produksi, jam tiba sebaiknya dicatat saat file diterima.

## 11. Skalabilitas dan optimasi (dari ~10 ribu ke >20 juta baris per hari)

Hari ini datanya sekitar 12 ribu transaksi. Kalau naik menjadi lebih dari 20 juta transaksi **per hari**, itu sekitar 2.000 kali lipat, atau kira-kira 7,3 miliar baris dalam setahun. Pertumbuhan ini diperkirakan terjadi dalam 2 tahun, jadi peralihannya bisa dilakukan bertahap, tidak harus sekaligus. Di skala itu, cara yang sekarang masih berjalan tetapi akan lambat, mahal, dan sulit dipulihkan kalau ada yang gagal.

Kabar baiknya, susunan Bronze, Silver, dan Gold tidak perlu dibongkar. Prinsipnya tetap sama: data mentah disimpan utuh, dibersihkan, lalu disajikan. Yang berubah adalah tempat menyimpan, mesin yang mengolah, dan cara menjalankannya.

Semua yang ada di bagian ini adalah **rekomendasi**. Yang sudah dipasang di proyek ini ditandai dengan jelas.

**Ringkasan jawaban (rinciannya di 11.1 sampai 11.8):**

1. **Arsitektur:** susunan Bronze, Silver, Gold tetap; file dipindah ke object storage dalam format Parquet, diolah di BigQuery berbayar, dikelola dengan dbt, dan dijadwalkan dengan Airflow.
2. **Partisi:** tabel fakta dibagi per tanggal transaksi (harian) dan dikelompokkan per cabang dan pelanggan, dengan kewajiban memfilter tanggal.
3. **Optimasi ETL:** proses hanya data yang berubah, baca kolom yang perlu saja, bersihkan sebelum join, dan sediakan tabel ringkasan untuk dashboard.
4. **Spark vs SQL:** tetap SQL di BigQuery, karena pekerjaannya berbentuk tabel; Spark baru dipakai untuk logika rumit, data mentah raksasa, atau real-time.
5. **Bottleneck:** ukur durasi per langkah dari run log, lalu perbaiki yang paling lambat: kunci tidak unik, data tidak merata, query tanpa filter tanggal, atau proses yang bisa paralel.
6. **Retry dan recovery:** setiap langkah aman diulang; gangguan sementara dicoba lagi otomatis, masalah data langsung berhenti dan dicatat; pemulihan dibangun ulang dari Bronze.
7. **Hemat biaya:** baca data sesedikit mungkin lewat partisi, pilihan kolom, dan tabel ringkasan, ditambah batas anggaran dan cek biaya sebelum query besar.
8. **Siap produksi:** alert diteruskan ke tim, orkestrator, tes dbt, staging sebelum rilis, data contract dengan sumber, dan penyamaran data pribadi sesuai UU PDP.

### 1. Desain ulang arsitektur

| Komponen | Sekarang | Untuk 20 juta baris per hari |
|---|---|---|
| Penyimpanan file | Folder `raw/`, file Excel | Object storage (GCS atau S3), format Parquet, dibagi per tanggal |
| Warehouse | DuckDB lokal dan BigQuery sandbox (logikanya sama) | BigQuery berbayar |
| Transformasi | SQL dijalankan dari Python | SQL yang sama dikelola dengan dbt |
| Penjadwalan | cron lokal dan GitHub Actions harian pukul 02.00 WIB, tanpa retry per langkah | Airflow atau Composer |
| Cara memuat | Hanya file baru, dan Silver hanya menghitung ulang transaksi di file baru | MERGE incremental per partisi tanggal |
| Sumber | File harian | Ambil perubahan langsung dari database sumber (CDC) atau berdasarkan `updated_at` |

Alasan setiap perubahan:

- **Penyimpanan file.** Excel punya batas sekitar 1 juta baris per sheet, jadi tidak mungkin menampung 20 juta baris per hari. Parquet menyimpan data per kolom dan terkompresi, sehingga ukurannya jauh lebih kecil dan lebih cepat dibaca. Object storage seperti GCS bisa menampung data sebesar apa pun dengan biaya murah, dan menjadi tempat Bronze yang baru.
- **Warehouse.** BigQuery sandbox yang dipakai sekarang gratis tetapi terbatas: tidak boleh memakai perintah ubah data seperti MERGE, dan tabelnya hilang setelah 60 hari. Untuk data sungguhan dibutuhkan BigQuery berbayar. Mesinnya sama, jadi SQL yang sudah ditulis tetap terpakai.
- **Transformasi.** SQL-nya tidak perlu ditulis ulang. dbt hanya merapikan pengelolaannya: urutan tabel diatur otomatis, setiap tabel punya tes (misalnya kunci harus unik), dan dokumentasinya terbentuk dari kode. Ini penting saat jumlah tabel dan anggota tim bertambah.
- **Penjadwalan.** cron dan GitHub Actions menjalankan semua langkah dari awal. Kalau satu langkah gagal, seluruh run dianggap gagal. Airflow bisa mengulang langkah yang gagal saja, menunggu langkah sebelumnya selesai, dan memberi tahu kalau SLA terlewat.
- **Cara memuat dan sumber.** Prinsip "hanya proses yang berubah" sudah dipakai sekarang. Di skala besar, prinsip ini diterapkan per potongan tanggal, dan perubahan diambil langsung dari database sumber, sehingga tidak perlu menunggu file harian dikirim.

### 2. Strategi partisi

**Masalahnya:** BigQuery menagih biaya dan menghabiskan waktu berdasarkan jumlah data yang dibaca. Tanpa partisi, laporan "penjualan minggu ini" tetap membaca seluruh tabel, yang setelah setahun bisa berisi miliaran baris.

**Rekomendasinya:** partisi, yaitu membagi tabel besar menjadi potongan per tanggal, sehingga query hanya membaca potongan yang dibutuhkan.

| Tabel | Dipartisi per | Dikelompokkan (cluster) per | Alasan |
|---|---|---|---|
| Fakta transaksi (Gold) | Tanggal transaksi, harian | Cabang dan pelanggan | Hampir semua laporan memfilter tanggal, lalu cabang atau pelanggan |
| Bronze | Tanggal muat (`_ingested_at`) | - | Memudahkan memuat ulang atau menghapus satu kiriman tertentu |

- **Contohnya:** laporan seminggu cukup membaca 7 potongan harian, bukan seluruh riwayat.
- **Wajib menyebut rentang tanggal.** Aturan `require_partition_filter` membuat query yang lupa memfilter tanggal langsung ditolak, sehingga tidak ada query yang tanpa sengaja membaca seluruh tabel dan menimbulkan tagihan besar.
- **MERGE juga dibatasi.** Proses pembaruan hanya menyentuh potongan tanggal dalam jendela ke belakang (misalnya 3 hari terakhir), bukan seluruh tabel.

**Sudah dipasang di proyek ini:** tabel fakta di BigQuery dipartisi **per bulan** (`RANGE_BUCKET` pada `date_key`) dan dikelompokkan per `branch_key` dan `customer_key`. Saya memakai per bulan karena BigQuery sandbox menghapus partisi tanggal yang lebih tua dari 60 hari, sedangkan data studi kasus berasal dari Juni 2026. Untuk 20 juta baris per hari, rekomendasinya partisi **per hari**.

### 3. Optimasi performa ETL

Prinsipnya: **kerjakan sesedikit mungkin, dan kerjakan di tempat yang tepat.**

| Cara | Penjelasan | Contoh di proyek ini |
|---|---|---|
| Proses hanya yang berubah | Jangan memuat ulang semua data setiap hari. Ambil yang baru atau berubah saja | Sudah dipasang: file yang sama dilewati lewat hash, dan Silver hanya menghitung ulang transaksi di file baru |
| Simpan per kolom, baca kolom yang perlu saja | Parquet dan BigQuery menyimpan data per kolom. Query yang hanya membaca 3 kolom jauh lebih cepat daripada `SELECT *` | SQL Silver sudah memilih kolom secara eksplisit |
| Bersihkan dan filter sebelum join | Join adalah langkah paling berat. Buang data dobel dan baris yang tidak perlu dulu, baru digabung | Sudah dipasang: data pelanggan dibuat unik di Silver sebelum digabung di Gold |
| Join hanya ke tabel yang kuncinya unik | Kunci yang tidak unik membuat baris berlipat dan proses melambat | Pelajaran dari Insiden 2 |
| Siapkan tabel ringkasan | Dashboard membaca tabel ringkasan harian, bukan jutaan baris transaksi setiap kali dibuka | Sudah ada: `agg_daily_branch` (9.799 baris, bukan 11.747 transaksi) |
| Sebar tabel kecil saat join | Tabel kecil seperti cabang dan tanggal dikirim ke semua mesin (broadcast join), sehingga tabel besar tidak perlu dipindahkan | Rekomendasi untuk skala besar |

### 4. Kapan memakai Spark, kapan cukup SQL

Spark adalah mesin pengolah data yang membagi pekerjaan ke banyak komputer sekaligus. Spark kuat, tetapi lebih rumit dirawat dan butuh keahlian khusus.

| Cukup SQL di warehouse | Perlu Spark |
|---|---|
| Pekerjaan berbentuk tabel: filter, join, agregasi, MERGE | Logika yang sulit ditulis dengan SQL, misalnya parsing teks rumit atau machine learning |
| Datanya sudah ada di warehouse | Data mentah sangat besar di object storage yang harus diolah dulu sebelum masuk warehouse |
| Tim lebih kuat di SQL dan ingin perawatan sederhana | Data mengalir terus (streaming) atau harus diproses hampir real-time |

**Rekomendasi saya untuk kasus ini: tetap SQL di BigQuery.** Alasannya:
- Semua transformasi di proyek ini berbentuk tabel: membersihkan, menggabungkan, dan menjumlahkan.
- BigQuery sendiri sudah membagi pekerjaan ke banyak mesin secara otomatis. 20 juta baris per hari masih tergolong ringan untuknya.
- Menambah Spark berarti menambah sistem yang harus dirawat, tanpa manfaat yang sebanding.

Spark baru layak dipertimbangkan kalau muncul kebutuhan di kolom kanan, misalnya data transaksi harus diproses secara real-time untuk deteksi penipuan.

### 5. Mengurangi bottleneck

Bottleneck adalah langkah paling lambat yang menahan seluruh proses. **Prinsipnya: ukur dulu, baru perbaiki.** Memperbaiki langkah yang bukan paling lambat tidak akan mempercepat apa pun.

**Cara menemukannya:** run log (`ops.run_log`) sudah mencatat durasi setiap langkah di setiap run. Dari situ langsung kelihatan langkah mana yang paling lama dan apakah durasinya makin lama dari hari ke hari.

**Penyebab yang paling sering, dan cara mengatasinya:**

| Penyebab | Gejalanya | Cara mengatasi |
|---|---|---|
| Join ke kunci yang tidak unik | Jumlah baris berlipat, proses melambat (seperti Insiden 2) | Pastikan kunci unik sebelum join, cek jumlah baris sebelum dan sesudah |
| Data tidak merata (skew) | Satu cabang jauh lebih besar, sehingga satu mesin bekerja paling lama sementara yang lain menunggu | Pecah kelompok yang besar, atau proses terpisah |
| Membaca seluruh tabel | Query lambat dan mahal karena tidak memfilter tanggal | Partisi dan wajib filter tanggal (poin 2) |
| Proses berurutan yang sebenarnya bisa paralel | Memuat ulang 30 hari satu per satu | Jalankan beberapa tanggal sekaligus, dengan batas jumlah agar tidak membebani sistem |

### 6. Retry dan recovery

Di skala besar, kegagalan pasti terjadi: jaringan putus, kuota habis, atau sumber mengirim data rusak. Yang penting adalah **pipeline bisa diulang dengan aman dan dipulihkan dengan cepat**.

**a. Setiap langkah aman diulang (idempoten).** Menjalankan langkah yang sama dua kali harus menghasilkan data yang sama, bukan dobel. Caranya: file dikenali lewat hash, dan data disimpan dengan MERGE atau ditulis ulang per potongan tanggal, bukan ditempel begitu saja. **Sudah dipasang dan diuji:** di `scripts/06_uji_pipeline.py`, retry tidak mengubah hasil sama sekali.

**b. Bedakan jenis kegagalan sebelum mencoba lagi.**

| Jenis kegagalan | Contoh | Tindakan |
|---|---|---|
| Sementara | Jaringan putus, kuota BigQuery habis | Coba lagi otomatis, dengan jeda yang makin panjang (1 menit, 2 menit, 4 menit, dan seterusnya) |
| Masalah data | Kolom wajib hilang, quality gate gagal | **Jangan** dicoba lagi, karena hasilnya akan sama. Pipeline berhenti dan mencatat alert untuk diperiksa |

**c. Watermark disimpan setelah run berhasil.** Watermark adalah penanda sampai mana data sudah dimuat. Karena baru disimpan setelah berhasil, run yang gagal bisa diulang dari titik yang sama tanpa ada data yang terlewat.

**d. Pemulihan dari Bronze.** Bronze tidak pernah mengubah data lama. Kalau ada data rusak di Silver atau Gold, cukup bangun ulang tanggal yang terdampak dari Bronze, tanpa meminta ulang data ke sumber.

**e. Satu run aktif per tabel.** Kalau dua run berjalan bersamaan pada tabel yang sama, keduanya bisa saling menimpa. Orkestrator mencegah hal itu.

### 7. Hemat biaya di cloud

Di BigQuery, biaya terbesar biasanya berasal dari **jumlah data yang dibaca setiap query**, bukan dari penyimpanan. Jadi kuncinya adalah membaca sesedikit mungkin.

| Cara | Kenapa menghemat |
|---|---|
| Partisi dan cluster, wajib filter tanggal | Query hanya membaca potongan tanggal yang dibutuhkan |
| Pilih kolom yang dibutuhkan saja | BigQuery menagih per kolom yang dibaca. `SELECT *` membaca semuanya |
| Dashboard membaca tabel ringkasan | Puluhan orang membuka dashboard setiap hari. Membaca tabel ringkasan jauh lebih murah daripada tabel transaksi mentah |
| Data lama dipindah ke penyimpanan murah | Bronze yang jarang dibuka dipindah ke kelas penyimpanan yang lebih murah |
| Cek perkiraan biaya sebelum query besar | Dry run menunjukkan berapa data yang akan dibaca tanpa benar-benar menjalankan query |
| Batas biaya dan alert anggaran | Tim diberi tahu sebelum tagihan melewati batas |

**Sudah dipasang di proyek ini:** partisi bulanan di BigQuery, tabel ringkasan `agg_daily_branch`, dan SQL Silver yang memilih kolom secara eksplisit.

### 8. Perbaikan agar siap produksi

Pipeline ini sudah berjalan terjadwal di cloud, tetapi untuk dipakai sungguhan di perusahaan masih ada yang perlu ditambahkan:

| Perbaikan | Kondisi sekarang | Kenapa perlu |
|---|---|---|
| Alert diteruskan ke tim | Alert sudah tercatat di `ops.alerts`, tetapi belum dikirim ke mana pun | Supaya petugas jaga langsung tahu tanpa harus membuka tabel |
| Orkestrator | cron dan GitHub Actions | Retry per langkah, urutan antar-tabel, dan pemantauan SLA |
| Tes otomatis setiap run | 9 cek kualitas sudah ada | Ditambah tes dbt (unik, tidak kosong, rujukan valid, nilai yang diizinkan, kesegaran) untuk setiap tabel |
| Uji coba sebelum rilis | Perubahan langsung ke satu lingkungan | Perubahan SQL diuji di lingkungan staging dulu (CI/CD), supaya kesalahan tidak sampai ke produksi |
| Kesepakatan dengan sumber | Belum ada | Data contract tertulis, supaya perubahan kolom diberitahukan sebelum rilis (pelajaran Insiden 3) |
| Keamanan dan privasi | Akses cloud sudah memakai izin minimal, dan kunci hanya tersimpan di GitHub Secrets | Data pribadi pelanggan (email, telepon, tanggal lahir) disamarkan sesuai UU PDP |
| Dokumentasi | README dan komentar di kode | Setiap tabel punya pemilik dan catatan asal-usul datanya (lineage) |

## 12. Asumsi dan batasan

Beberapa keputusan saya ambil dengan asumsi, karena datanya tidak cukup untuk memastikan. Semuanya perlu dikonfirmasi ke pemilik data.

- **Pelanggan dobel:** tabel pelanggan tidak punya `updated_at`, jadi saya menganggap baris pertama di file sebagai data asli. Ini asumsi, bukan fakta. Semua versi tetap disimpan di `silver.customers_conflict` untuk dicek.
- **Transaksi dengan `updated_at` yang sama persis (8 transaksi):** yang dipakai adalah yang terakhir dimuat (`_ingested_at`), lalu urutan barisnya (`_row_num`).
- **Cabang tidak aktif dan transaksi sebelum cabang buka** diberi tanda, bukan ditolak. Status cabang bisa berubah setelah transaksi terjadi, dan tanggal buka bisa salah input.
- **Mata uang:** USD dan IDR punya sebaran nilai yang mirip (median keduanya sekitar 2,5 juta), sehingga kemungkinan USD sebenarnya IDR yang salah label. Sampai ada konfirmasi, total dipisah per mata uang.
- **Waktu acuan monitoring** disimulasikan, karena datanya statis.
- **Zona waktu:** semua waktu di kedua versi memakai UTC. Run awal sebelum 6 Desember 2026 sekitar pukul 15.00 WIB masih memakai jam lokal (WIB) di `run_id` dan `batch_id`, jadi urutkan run berdasarkan `started_at`, bukan `run_id`.
- **BigQuery sandbox** tidak mengizinkan perintah ubah data (DML), jadi Silver incremental menulis ulang tabel. Di BigQuery berbayar diganti MERGE. Tabel di sandbox juga kedaluwarsa setelah 60 hari.
- **Simulasi insiden** memakai data yang sama dengan asumsi yang dijelaskan di setiap script. Hasilnya membuktikan cara kerja masalahnya, bukan kejadian nyata di produksi.
- **Ambang monitoring** adalah nilai awal yang hati-hati, bukan hasil pengukuran.

## 13. Reproduksibilitas

- Sumber: `raw/study_case.xlsx` (sheet transactions, customers, branches).
- Stack lokal: Python 3.13, pandas, DuckDB, openpyxl.
- Stack cloud: Google BigQuery (lokasi asia-southeast2), google-cloud-bigquery, GitHub Actions.
- Aturan transformasi: seluruhnya di `sql/` (satu tempat untuk setiap definisi).
- Menjalankan ulang dari nol: hapus `warehouse.duckdb`, lalu `python pipeline.py`.