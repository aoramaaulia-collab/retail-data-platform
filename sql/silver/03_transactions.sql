-- =====================================================================
-- SILVER: transactions (INCREMENTAL)
-- Urutan: (0) tentukan transaksi yang perlu diproses -> (1) tipe data
--         -> (2) dedup -> (3) validasi -> (4) MERGE ke tabel Silver -> (5) flag
-- Masalah yang ditangani: duplicate records, late updated records,
-- null values, invalid amounts, broken foreign keys, inactive branch,
-- transaksi sebelum cabang dibuka.
--
-- Cara kerja incremental:
--   Hanya transaction_id yang muncul di batch Bronze yang BELUM diproses
--   (ops.silver_processed_batches) yang dihitung ulang. Untuk transaksi itu,
--   SEMUA versinya dari semua batch ikut dibandingkan, jadi data yang datang
--   terlambat (versi baru di file berikutnya) tetap menang kalau updated_at-nya
--   lebih baru. Hasil lama untuk transaksi itu dihapus lalu diganti
--   (delete + insert per kunci = MERGE yang idempoten).
--   Run pertama: semua batch belum diproses, jadi hasilnya sama dengan full load.
-- =====================================================================

-- (1) Tipe data untuk SELURUH Bronze, sebagai VIEW (tidak disalin, selalu terbaru).
--     TRY_CAST: nilai yang gagal dikonversi menjadi NULL, ditangkap validasi.
CREATE OR REPLACE VIEW silver.transactions_typed AS
SELECT
    TRIM(transaction_id)                        AS transaction_id,
    TRIM(customer_id)                           AS customer_id,
    TRIM(branch_id)                             AS branch_id,
    TRY_CAST(transaction_date AS TIMESTAMP)     AS transaction_date,
    TRY_CAST(amount AS DECIMAL(18, 2))          AS amount,
    amount                                      AS amount_raw,
    TRIM(payment_method)                        AS payment_method,
    UPPER(TRIM(transaction_status))             AS transaction_status,
    UPPER(TRIM(channel))                        AS channel,
    TRY_CAST(updated_at AS TIMESTAMP)           AS updated_at,
    UPPER(TRIM(merchant_category))              AS merchant_category,
    UPPER(TRIM(device_type))                    AS device_type,
    UPPER(TRIM(currency))                       AS currency,
    UPPER(TRIM(fraud_flag)) = 'Y'               AS is_fraud_flag,
    NULLIF(TRIM(promo_code), '')                AS promo_code,
    _row_num, _batch_id, _ingested_at
FROM bronze.transactions;

-- (0) Transaksi yang perlu diproses: yang muncul di batch baru.
CREATE OR REPLACE TEMP TABLE _keys AS
SELECT DISTINCT transaction_id
FROM silver.transactions_typed
WHERE _batch_id NOT IN (SELECT batch_id FROM ops.silver_processed_batches);

-- Semua versi dari transaksi yang terdampak (dari batch lama maupun baru)
CREATE OR REPLACE TEMP TABLE _scope AS
SELECT t.* FROM silver.transactions_typed t
WHERE EXISTS (SELECT 1 FROM _keys k WHERE k.transaction_id IS NOT DISTINCT FROM t.transaction_id);

-- (2) Dedup: satu baris per transaction_id, versi updated_at TERBARU menang.
--     Tie-breaker: yang paling akhir dimuat, lalu baris paling bawah.
CREATE OR REPLACE TEMP TABLE _ranked AS
SELECT *,
       ROW_NUMBER() OVER (
           PARTITION BY transaction_id
           ORDER BY updated_at DESC NULLS LAST, _ingested_at DESC, _row_num DESC
       ) AS version_rank
FROM _scope;

-- (3) Validasi pada versi terbaru. Satu alasan per baris (yang pertama gagal).
CREATE OR REPLACE TEMP TABLE _checked AS
SELECT *,
    CASE
        WHEN transaction_id IS NULL                 THEN 'transaction_id_null'
        WHEN transaction_date IS NULL               THEN 'transaction_date_invalid'
        WHEN amount IS NULL AND amount_raw IS NULL  THEN 'amount_null'
        WHEN amount IS NULL                         THEN 'amount_not_numeric'
        WHEN amount <= 0                            THEN 'amount_not_positive'
        WHEN updated_at < transaction_date          THEN 'updated_before_transaction'
    END AS reject_reason
FROM _ranked
WHERE version_rank = 1;

-- Tabel tujuan dibuat sekali (kosong) bila belum ada
CREATE TABLE IF NOT EXISTS silver.transactions_superseded AS
SELECT * EXCLUDE (version_rank), 'superseded_by_newer_updated_at' AS reason FROM _ranked LIMIT 0;
CREATE TABLE IF NOT EXISTS silver.transactions_rejected AS
SELECT * EXCLUDE (version_rank) FROM _checked LIMIT 0;
CREATE TABLE IF NOT EXISTS silver.transactions_base AS
SELECT * EXCLUDE (version_rank, reject_reason, amount_raw) FROM _checked LIMIT 0;

-- (4) MERGE per kunci: hapus hasil lama transaksi terdampak, masukkan hasil baru.
--     Dijalankan ulang (retry) dengan input sama -> hasil sama (idempoten).
DELETE FROM silver.transactions_superseded t
WHERE EXISTS (SELECT 1 FROM _keys k WHERE k.transaction_id IS NOT DISTINCT FROM t.transaction_id);
DELETE FROM silver.transactions_rejected t
WHERE EXISTS (SELECT 1 FROM _keys k WHERE k.transaction_id IS NOT DISTINCT FROM t.transaction_id);
DELETE FROM silver.transactions_base t
WHERE EXISTS (SELECT 1 FROM _keys k WHERE k.transaction_id IS NOT DISTINCT FROM t.transaction_id);

-- Versi lama yang tergantikan (disimpan untuk audit, bukan dibuang diam-diam)
INSERT INTO silver.transactions_superseded BY NAME
SELECT * EXCLUDE (version_rank), 'superseded_by_newer_updated_at' AS reason
FROM _ranked WHERE version_rank > 1;

INSERT INTO silver.transactions_rejected BY NAME
SELECT * EXCLUDE (version_rank) FROM _checked WHERE reject_reason IS NOT NULL;

INSERT INTO silver.transactions_base BY NAME
SELECT * EXCLUDE (version_rank, reject_reason, amount_raw) FROM _checked WHERE reject_reason IS NULL;

-- Batch yang sudah diproses dicatat, supaya tidak diproses ulang
INSERT INTO ops.silver_processed_batches
SELECT DISTINCT _batch_id, now() FROM bronze.transactions
WHERE _batch_id NOT IN (SELECT batch_id FROM ops.silver_processed_batches);

-- (5) Flag dihitung ulang setiap run, karena master (customers, branches)
--     bisa berubah walau transaksinya tidak. FK rusak TIDAK dibuang: ditandai.
CREATE OR REPLACE TABLE silver.transactions AS
SELECT
    t.*,
    c.customer_id IS NULL                               AS is_unknown_customer,
    b.branch_id   IS NULL                               AS is_unknown_branch,
    COALESCE(NOT b.is_active, FALSE)                    AS is_branch_inactive,
    COALESCE(CAST(t.transaction_date AS DATE) < b.opening_date, FALSE) AS is_before_branch_open,
    COALESCE(c.has_conflict, FALSE)                     AS is_customer_conflict
FROM silver.transactions_base t
LEFT JOIN silver.customers c ON t.customer_id = c.customer_id   -- LEFT: tidak ada yang hilang
LEFT JOIN silver.branches  b ON t.branch_id   = b.branch_id;