-- =====================================================================
-- GOLD: dimensi (star schema)
-- Setiap dimensi punya surrogate key unik + satu baris UNKNOWN (key -1)
-- agar transaksi dengan FK rusak tetap bisa di-join tanpa hilang.
-- =====================================================================

CREATE OR REPLACE TABLE gold.dim_customer AS
SELECT -1 AS customer_key, 'UNKNOWN' AS customer_id, 'Unknown customer' AS customer_name,
       NULL AS city, NULL AS customer_segment, NULL AS customer_status, NULL AS kyc_status,
       NULL AS income_band, FALSE AS has_conflict
UNION ALL
SELECT ROW_NUMBER() OVER (ORDER BY customer_id) AS customer_key,
       customer_id, customer_name, city, customer_segment, customer_status, kyc_status,
       income_band, has_conflict
FROM silver.customers;

CREATE OR REPLACE TABLE gold.dim_branch AS
SELECT -1 AS branch_key, 'UNKNOWN' AS branch_id, 'Unknown branch' AS branch_name,
       NULL AS region, NULL AS city, NULL AS branch_type, NULL AS branch_status,
       NULL::BOOLEAN AS is_active, NULL::DATE AS opening_date
UNION ALL
SELECT ROW_NUMBER() OVER (ORDER BY branch_id) AS branch_key,
       branch_id, branch_name, region, city, branch_type, branch_status, is_active, opening_date
FROM silver.branches;

CREATE OR REPLACE TABLE gold.dim_date AS
SELECT
    CAST(STRFTIME(d, '%Y%m%d') AS INTEGER) AS date_key,
    CAST(d AS DATE)                        AS date,
    YEAR(d)                                AS year,
    QUARTER(d)                             AS quarter,
    MONTH(d)                               AS month,
    STRFTIME(d, '%Y-%m')                   AS year_month,
    DAYOFWEEK(d)                           AS day_of_week,
    DAYOFWEEK(d) IN (0, 6)                 AS is_weekend
FROM (
    SELECT UNNEST(GENERATE_SERIES(
        (SELECT CAST(MIN(transaction_date) AS DATE) FROM silver.transactions),
        (SELECT CAST(MAX(transaction_date) AS DATE) FROM silver.transactions),
        INTERVAL 1 DAY)) AS d
);