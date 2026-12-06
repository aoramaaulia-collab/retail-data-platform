-- =====================================================================
-- SILVER: transactions (BigQuery, INCREMENTAL)
-- Logika sama dengan versi DuckDB: hanya transaction_id dari batch yang belum
-- diproses yang dihitung ulang, dengan membandingkan SEMUA versinya.
--
-- Perbedaan karena BigQuery SANDBOX tidak mengizinkan DML (INSERT/DELETE/MERGE):
-- "MERGE" dilakukan dengan menulis ulang tabel (CREATE OR REPLACE ... AS SELECT):
--   baris lama yang tidak terdampak + hasil baru untuk transaksi terdampak.
-- Di BigQuery berbayar, langkah ini diganti satu pernyataan MERGE.
-- Tabel bantu (silver.stg_*) dipakai sebagai pengganti TEMP TABLE supaya setiap
-- pernyataan bisa dijalankan dan diperiksa sendiri-sendiri.
-- Pencatatan batch yang sudah diproses dilakukan pipeline_bq.py setelah
-- skrip ini sukses (load job), jadi gagal di tengah = aman di-retry.
-- =====================================================================

-- (1) Tipe data untuk seluruh Bronze sebagai VIEW
CREATE OR REPLACE VIEW silver.transactions_typed AS
SELECT
    TRIM(transaction_id)                        AS transaction_id,
    TRIM(customer_id)                           AS customer_id,
    TRIM(branch_id)                             AS branch_id,
    SAFE_CAST(transaction_date AS DATETIME)     AS transaction_date,
    SAFE_CAST(amount AS NUMERIC)                AS amount,
    amount                                      AS amount_raw,
    TRIM(payment_method)                        AS payment_method,
    UPPER(TRIM(transaction_status))             AS transaction_status,
    UPPER(TRIM(channel))                        AS channel,
    SAFE_CAST(updated_at AS DATETIME)           AS updated_at,
    UPPER(TRIM(merchant_category))              AS merchant_category,
    UPPER(TRIM(device_type))                    AS device_type,
    UPPER(TRIM(currency))                       AS currency,
    UPPER(TRIM(fraud_flag)) = 'Y'               AS is_fraud_flag,
    NULLIF(TRIM(promo_code), '')                AS promo_code,
    _row_num, _batch_id, _ingested_at
FROM bronze.transactions;

-- (0) Transaksi yang perlu diproses: yang muncul di batch baru
CREATE OR REPLACE TABLE silver.stg_keys AS
SELECT DISTINCT COALESCE(transaction_id, '<NULL>') AS k   -- '<NULL>': transaction_id kosong tetap ikut
FROM silver.transactions_typed
WHERE _batch_id NOT IN (SELECT batch_id FROM ops.silver_processed_batches);

-- Semua versi dari transaksi terdampak
CREATE OR REPLACE TABLE silver.stg_scope AS
SELECT t.* FROM silver.transactions_typed t
WHERE COALESCE(t.transaction_id, '<NULL>') IN (SELECT k FROM silver.stg_keys);

-- (2) Dedup: versi updated_at terbaru menang
CREATE OR REPLACE TABLE silver.stg_ranked AS
SELECT *,
       ROW_NUMBER() OVER (
           PARTITION BY transaction_id
           ORDER BY updated_at DESC NULLS LAST, _ingested_at DESC, _row_num DESC
       ) AS version_rank
FROM silver.stg_scope;

-- (3) Validasi versi terbaru
CREATE OR REPLACE TABLE silver.stg_checked AS
SELECT *,
    CASE
        WHEN transaction_id IS NULL                 THEN 'transaction_id_null'
        WHEN transaction_date IS NULL               THEN 'transaction_date_invalid'
        WHEN amount IS NULL AND amount_raw IS NULL  THEN 'amount_null'
        WHEN amount IS NULL                         THEN 'amount_not_numeric'
        WHEN amount <= 0                            THEN 'amount_not_positive'
        WHEN updated_at < transaction_date          THEN 'updated_before_transaction'
    END AS reject_reason
FROM silver.stg_ranked
WHERE version_rank = 1;

-- Tabel tujuan dibuat kosong bila belum ada
CREATE TABLE IF NOT EXISTS silver.transactions_superseded AS
SELECT * EXCEPT (version_rank), 'superseded_by_newer_updated_at' AS reason FROM silver.stg_ranked WHERE FALSE;
CREATE TABLE IF NOT EXISTS silver.transactions_rejected AS
SELECT * EXCEPT (version_rank) FROM silver.stg_checked WHERE FALSE;
CREATE TABLE IF NOT EXISTS silver.transactions_base
CLUSTER BY transaction_id AS
SELECT * EXCEPT (version_rank, reject_reason, amount_raw) FROM silver.stg_checked WHERE FALSE;

-- (4) "MERGE": baris lama yang tidak terdampak + hasil baru
CREATE OR REPLACE TABLE silver.stg_superseded_baru AS
SELECT * FROM silver.transactions_superseded t
WHERE COALESCE(t.transaction_id, '<NULL>') NOT IN (SELECT k FROM silver.stg_keys)
UNION ALL
SELECT * EXCEPT (version_rank), 'superseded_by_newer_updated_at' AS reason
FROM silver.stg_ranked WHERE version_rank > 1;

CREATE OR REPLACE TABLE silver.stg_rejected_baru AS
SELECT * FROM silver.transactions_rejected t
WHERE COALESCE(t.transaction_id, '<NULL>') NOT IN (SELECT k FROM silver.stg_keys)
UNION ALL
SELECT * EXCEPT (version_rank) FROM silver.stg_checked WHERE reject_reason IS NOT NULL;

CREATE OR REPLACE TABLE silver.stg_base_baru AS
SELECT * FROM silver.transactions_base t
WHERE COALESCE(t.transaction_id, '<NULL>') NOT IN (SELECT k FROM silver.stg_keys)
UNION ALL
SELECT * EXCEPT (version_rank, reject_reason, amount_raw) FROM silver.stg_checked WHERE reject_reason IS NULL;

CREATE OR REPLACE TABLE silver.transactions_superseded AS SELECT * FROM silver.stg_superseded_baru;
CREATE OR REPLACE TABLE silver.transactions_rejected AS SELECT * FROM silver.stg_rejected_baru;
CREATE OR REPLACE TABLE silver.transactions_base CLUSTER BY transaction_id AS SELECT * FROM silver.stg_base_baru;

-- (5) Flag dihitung ulang setiap run (master bisa berubah)
CREATE OR REPLACE TABLE silver.transactions
CLUSTER BY transaction_id AS
SELECT
    t.*,
    c.customer_id IS NULL                                   AS is_unknown_customer,
    b.branch_id   IS NULL                                   AS is_unknown_branch,
    COALESCE(NOT b.is_active, FALSE)                        AS is_branch_inactive,
    COALESCE(DATE(t.transaction_date) < b.opening_date, FALSE) AS is_before_branch_open,
    COALESCE(c.has_conflict, FALSE)                         AS is_customer_conflict
FROM silver.transactions_base t
LEFT JOIN silver.customers c ON t.customer_id = c.customer_id
LEFT JOIN silver.branches  b ON t.branch_id   = b.branch_id;

-- Jumlah transaksi yang diproses ulang (dibaca pipeline_bq.py)
SELECT COUNT(*) AS n_kunci FROM silver.stg_keys;