-- =====================================================================
-- SILVER: customers
-- Masalah yang ditangani: duplicate master data (customer_id dobel).
-- Tabel customers tidak punya updated_at, jadi tidak ada cara pasti
-- untuk tahu baris mana yang terbaru.
-- Customers adalah snapshot penuh: hanya batch TERAKHIR yang dibaca, supaya
-- pengiriman ulang file tidak terhitung sebagai duplikat.
-- ASUMSI: baris yang muncul PERTAMA di file sumber (_row_num terkecil)
-- dianggap versi asli. Semua baris yang konflik disimpan di tabel
-- karantina untuk dicek pemilik data.
-- =====================================================================

CREATE OR REPLACE TABLE silver.customers_typed AS
SELECT
    TRIM(customer_id)                              AS customer_id,
    TRIM(customer_name)                            AS customer_name,
    TRIM(city)                            AS city,
    TRY_CAST(registration_date AS DATE)            AS registration_date,
    UPPER(TRIM(customer_status))                   AS customer_status,
    UPPER(TRIM(customer_segment))                  AS customer_segment,
    LOWER(TRIM(email))                             AS email,
    TRIM(phone_number)                             AS phone_number,
    TRY_CAST(birth_date AS DATE)                   AS birth_date,
    TRIM(occupation)                               AS occupation,
    TRIM(income_band)                              AS income_band,
    UPPER(TRIM(kyc_status))                        AS kyc_status,
    _row_num, _batch_id, _ingested_at
FROM bronze.customers
WHERE _batch_id = (SELECT MAX(_batch_id) FROM bronze.customers);

-- Karantina: semua baris milik customer_id yang muncul lebih dari sekali
CREATE OR REPLACE TABLE silver.customers_conflict AS
SELECT *,
       COUNT(*) OVER (PARTITION BY customer_id) AS versions
FROM silver.customers_typed
QUALIFY COUNT(*) OVER (PARTITION BY customer_id) > 1
ORDER BY customer_id, _row_num;

-- Satu baris per customer_id
CREATE OR REPLACE TABLE silver.customers AS
SELECT * EXCLUDE (rn),
       (n_versions > 1) AS has_conflict
FROM (
    SELECT *,
           ROW_NUMBER() OVER (PARTITION BY customer_id ORDER BY _row_num) AS rn,
           COUNT(*)     OVER (PARTITION BY customer_id)                   AS n_versions
    FROM silver.customers_typed
    WHERE customer_id IS NOT NULL
)
WHERE rn = 1;