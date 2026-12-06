-- =====================================================================
-- GOLD: fakta dan agregat
-- Grain fact_transactions: satu baris = satu transaksi (transaction_id).
-- Karena dimensi dijamin unik, jumlah baris fakta HARUS sama dengan
-- silver.transactions (dicek di quality/02_checks.sql).
-- =====================================================================

CREATE OR REPLACE TABLE gold.fact_transactions AS
SELECT
    t.transaction_id,
    CAST(STRFTIME(t.transaction_date, '%Y%m%d') AS INTEGER) AS date_key,
    COALESCE(dc.customer_key, -1)                            AS customer_key,
    COALESCE(db.branch_key, -1)                              AS branch_key,
    t.transaction_date,
    t.updated_at,
    t.amount,
    t.currency,
    t.transaction_status,
    t.payment_method,
    t.channel,
    t.merchant_category,
    t.device_type,
    t.promo_code,
    t.is_fraud_flag,
    t.is_unknown_customer,
    t.is_unknown_branch,
    t.is_branch_inactive,
    t.is_before_branch_open,
    t.is_customer_conflict
FROM silver.transactions t
LEFT JOIN gold.dim_customer dc ON t.customer_id = dc.customer_id
LEFT JOIN gold.dim_branch   db ON t.branch_id   = db.branch_id;

-- Agregat harian per cabang per currency.
-- Currency TIDAK dijumlahkan lintas mata uang (lihat temuan currency di README).
-- Definisi metrik ditulis SEKALI di sini, dipakai semua dashboard.
CREATE OR REPLACE TABLE gold.agg_daily_branch AS
SELECT
    CAST(f.transaction_date AS DATE)                                  AS transaction_day,
    b.branch_id,
    b.branch_name,
    b.region,
    f.currency,
    COUNT(*)                                                          AS txn_count,
    COUNT(*) FILTER (WHERE f.transaction_status = 'SUCCESS')          AS success_count,
    COUNT(*) FILTER (WHERE f.transaction_status = 'FAILED')           AS failed_count,
    COUNT(*) FILTER (WHERE f.transaction_status = 'PENDING')          AS pending_count,
    SUM(f.amount)                                                     AS total_amount_all_status,
    SUM(f.amount) FILTER (WHERE f.transaction_status = 'SUCCESS')     AS total_amount_success
FROM gold.fact_transactions f
JOIN gold.dim_branch b ON f.branch_key = b.branch_key
GROUP BY ALL;