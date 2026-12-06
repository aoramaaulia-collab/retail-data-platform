-- =====================================================================
-- SILVER: branches
-- Masalah yang ditangani: inactive records (disimpan dengan flag,
-- tidak dihapus) dan inconsistent records (nama cabang menyebut kota
-- yang berbeda dari kolom city). Tidak ada perbaikan otomatis karena
-- kita tidak tahu kolom mana yang benar: cukup ditandai.
-- =====================================================================

CREATE OR REPLACE TABLE silver.branches AS
SELECT
    TRIM(branch_id)                                   AS branch_id,
    TRIM(branch_name)                                 AS branch_name,
    TRIM(region)                             AS region,
    UPPER(TRIM(branch_status))                        AS branch_status,
    UPPER(TRIM(branch_status)) = 'ACTIVE'             AS is_active,
    UPPER(TRIM(branch_type))                          AS branch_type,
    DATE(SAFE_CAST(opening_date AS DATETIME))         AS opening_date,
    TRIM(manager_name)                                AS manager_name,
    TRIM(city)                               AS city,
    TRIM(SPLIT(branch_name, ' Branch')[SAFE_OFFSET(0)])      AS city_in_name,
    TRIM(SPLIT(branch_name, ' Branch')[SAFE_OFFSET(0)]) <> TRIM(city) AS city_mismatch,
    _row_num, _batch_id, _ingested_at
FROM bronze.branches
WHERE _batch_id = (SELECT MAX(_batch_id) FROM bronze.branches)   -- snapshot: batch terakhir saja
QUALIFY ROW_NUMBER() OVER (PARTITION BY TRIM(branch_id) ORDER BY _row_num) = 1;