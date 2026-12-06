-- =====================================================================
-- Gerbang kualitas: setiap baris hasil = satu cek. Kolom passed harus TRUE.
-- Pipeline berhenti (dan tidak "mempublikasikan" Gold) bila ada yang gagal.
-- =====================================================================

CREATE OR REPLACE TABLE quality.checks AS
SELECT 'rekonsiliasi: bronze = silver + rejected + superseded' AS check_name,
       (SELECT COUNT(*) FROM bronze.transactions) AS expected,
       (SELECT COUNT(*) FROM silver.transactions)
     + (SELECT COUNT(*) FROM silver.transactions_rejected)
     + (SELECT COUNT(*) FROM silver.transactions_superseded) AS actual
UNION ALL
SELECT 'silver.transactions: transaction_id unik',
       (SELECT COUNT(*) FROM silver.transactions),
       (SELECT COUNT(DISTINCT transaction_id) FROM silver.transactions)
UNION ALL
SELECT 'dim_customer: customer_id unik',
       (SELECT COUNT(*) FROM gold.dim_customer),
       (SELECT COUNT(DISTINCT customer_id) FROM gold.dim_customer)
UNION ALL
SELECT 'dim_branch: branch_id unik',
       (SELECT COUNT(*) FROM gold.dim_branch),
       (SELECT COUNT(DISTINCT branch_id) FROM gold.dim_branch)
UNION ALL
SELECT 'grain: baris fakta = baris silver (tidak ada fan-out)',
       (SELECT COUNT(*) FROM silver.transactions),
       (SELECT COUNT(*) FROM gold.fact_transactions)
UNION ALL
SELECT 'total amount: fakta = silver',
       (SELECT CAST(SUM(amount) AS BIGINT) FROM silver.transactions),
       (SELECT CAST(SUM(amount) AS BIGINT) FROM gold.fact_transactions)
UNION ALL
SELECT 'total amount: agregat = fakta',
       (SELECT CAST(SUM(amount) AS BIGINT) FROM gold.fact_transactions),
       (SELECT CAST(SUM(total_amount_all_status) AS BIGINT) FROM gold.agg_daily_branch)
UNION ALL
SELECT 'fakta: tidak ada key NULL',
       0,
       (SELECT COUNT(*) FROM gold.fact_transactions WHERE customer_key IS NULL OR branch_key IS NULL OR date_key IS NULL)
UNION ALL
SELECT 'fakta: semua date_key ada di dim_date',
       0,
       (SELECT COUNT(*) FROM gold.fact_transactions f
         WHERE NOT EXISTS (SELECT 1 FROM gold.dim_date d WHERE d.date_key = f.date_key));