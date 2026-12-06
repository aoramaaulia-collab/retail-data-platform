-- =====================================================================
-- Log kualitas data untuk batch ini: satu baris per aturan.
-- Menjawab "dari N baris, berapa yang dibuang/ditolak/ditandai dan kenapa".
-- =====================================================================

CREATE OR REPLACE TABLE quality.dq_log AS
WITH b AS (SELECT COUNT(*) AS n FROM bronze.transactions)
SELECT 'transactions' AS table_name, 'bronze_rows' AS rule, 'info' AS action,
       (SELECT n FROM b) AS rows_affected, (SELECT n FROM b) AS rows_base
UNION ALL
SELECT 'transactions', 'duplicate_transaction_id (versi lama)', 'superseded',
       (SELECT COUNT(*) FROM silver.transactions_superseded), (SELECT n FROM b)
UNION ALL
SELECT 'transactions', 'reject: ' || reject_reason, 'rejected', COUNT(*), (SELECT n FROM b)
FROM silver.transactions_rejected GROUP BY reject_reason
UNION ALL
SELECT 'transactions', 'silver_rows', 'info',
       (SELECT COUNT(*) FROM silver.transactions), (SELECT n FROM b)
UNION ALL
SELECT 'transactions', 'flag: unknown customer (FK rusak)', 'flagged',
       COUNT(*) FILTER (WHERE is_unknown_customer), (SELECT n FROM b) FROM silver.transactions
UNION ALL
SELECT 'transactions', 'flag: unknown branch (FK rusak)', 'flagged',
       COUNT(*) FILTER (WHERE is_unknown_branch), (SELECT n FROM b) FROM silver.transactions
UNION ALL
SELECT 'transactions', 'flag: cabang INACTIVE', 'flagged',
       COUNT(*) FILTER (WHERE is_branch_inactive), (SELECT n FROM b) FROM silver.transactions
UNION ALL
SELECT 'transactions', 'flag: transaksi sebelum cabang buka', 'flagged',
       COUNT(*) FILTER (WHERE is_before_branch_open), (SELECT n FROM b) FROM silver.transactions
UNION ALL
SELECT 'transactions', 'flag: customer dengan data konflik', 'flagged',
       COUNT(*) FILTER (WHERE is_customer_conflict), (SELECT n FROM b) FROM silver.transactions
UNION ALL
SELECT 'customers', 'rows_latest_batch', 'info', COUNT(*), COUNT(*) FROM silver.customers_typed
UNION ALL
SELECT 'customers', 'duplicate customer_id (dikarantina)', 'quarantined',
       (SELECT COUNT(*) FROM silver.customers_conflict) - (SELECT COUNT(DISTINCT customer_id) FROM silver.customers_conflict),
       (SELECT COUNT(*) FROM silver.customers_typed)
UNION ALL
SELECT 'customers', 'silver_rows', 'info', (SELECT COUNT(*) FROM silver.customers), (SELECT COUNT(*) FROM silver.customers_typed)
UNION ALL
SELECT 'branches', 'flag: INACTIVE', 'flagged', COUNT(*) FILTER (WHERE NOT is_active), COUNT(*) FROM silver.branches
UNION ALL
SELECT 'branches', 'flag: nama cabang beda kota dengan kolom city', 'flagged',
       COUNT(*) FILTER (WHERE city_mismatch), COUNT(*) FROM silver.branches;