-- =====================================================================
-- GOLD: dimensi (star schema)
-- Setiap dimensi punya surrogate key unik + satu baris UNKNOWN (key -1)
-- agar transaksi dengan FK rusak tetap bisa di-join tanpa hilang.
-- =====================================================================

CREATE OR REPLACE TABLE gold.dim_customer AS
SELECT -1 AS customer_key, 'UNKNOWN' AS customer_id, 'Unknown customer' AS customer_name,
       CAST(NULL AS STRING) AS city, CAST(NULL AS STRING) AS customer_segment,
       CAST(NULL AS STRING) AS customer_status, CAST(NULL AS STRING) AS kyc_status,
       CAST(NULL AS STRING) AS income_band, FALSE AS has_conflict
UNION ALL
SELECT ROW_NUMBER() OVER (ORDER BY customer_id) AS customer_key,
       customer_id, customer_name, city, customer_segment, customer_status, kyc_status,
       income_band, has_conflict
FROM silver.customers;

CREATE OR REPLACE TABLE gold.dim_branch AS
SELECT -1 AS branch_key, 'UNKNOWN' AS branch_id, 'Unknown branch' AS branch_name,
       CAST(NULL AS STRING) AS region, CAST(NULL AS STRING) AS city,
       CAST(NULL AS STRING) AS branch_type, CAST(NULL AS STRING) AS branch_status,
       CAST(NULL AS BOOL) AS is_active, CAST(NULL AS DATE) AS opening_date
UNION ALL
SELECT ROW_NUMBER() OVER (ORDER BY branch_id) AS branch_key,
       branch_id, branch_name, region, city, branch_type, branch_status, is_active, opening_date
FROM silver.branches;

CREATE OR REPLACE TABLE gold.dim_date AS
SELECT
    CAST(FORMAT_DATE('%Y%m%d', d) AS INT64)  AS date_key,
    d                                        AS date,
    EXTRACT(YEAR FROM d)                     AS year,
    EXTRACT(QUARTER FROM d)                  AS quarter,
    EXTRACT(MONTH FROM d)                    AS month,
    FORMAT_DATE('%Y-%m', d)                  AS year_month,
    EXTRACT(DAYOFWEEK FROM d)                AS day_of_week,      -- 1 = Minggu, 7 = Sabtu
    EXTRACT(DAYOFWEEK FROM d) IN (1, 7)      AS is_weekend
FROM UNNEST(GENERATE_DATE_ARRAY(
    (SELECT DATE(MIN(transaction_date)) FROM silver.transactions),
    (SELECT DATE(MAX(transaction_date)) FROM silver.transactions))) AS d;