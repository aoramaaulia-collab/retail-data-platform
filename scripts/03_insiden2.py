# %% [Insiden 2a] Siapkan koneksi dan alat ukur join
# Keluhan: setelah tabel transaksi di-join dengan tabel master,
# jumlah baris (dan total nilai) jauh lebih besar dari seharusnya (~10x).
import duckdb
import pandas as pd
from pathlib import Path

ROOT = Path.cwd()
if ROOT.name == "scripts":
    ROOT = ROOT.parent
con = duckdb.connect(str(ROOT / "warehouse.duckdb"), read_only=True)


def ukur_join(tabel_kiri, tabel_kanan, kunci, jenis="LEFT"):
    """Bandingkan jumlah baris dan total amount sebelum dan sesudah join."""
    sql = f"""
    WITH kiri AS (SELECT * FROM {tabel_kiri}),
         hasil AS (
           SELECT k.* FROM kiri k
           {jenis} JOIN {tabel_kanan} m ON k.{kunci} = m.{kunci}
         )
    SELECT
      (SELECT COUNT(*) FROM kiri)  AS baris_sebelum,
      (SELECT COUNT(*) FROM hasil) AS baris_sesudah,
      (SELECT SUM(TRY_CAST(amount AS DOUBLE)) FROM kiri)  AS total_sebelum,
      (SELECT SUM(TRY_CAST(amount AS DOUBLE)) FROM hasil) AS total_sesudah
    """
    r = con.sql(sql).df()
    r.insert(0, "join", f"{jenis} {tabel_kanan} ON {kunci}")
    r["rasio_baris"] = (r["baris_sesudah"] / r["baris_sebelum"]).round(4)
    return r


def cek_keunikan(tabel, kunci):
    """Join aman hanya kalau kunci di tabel sisi 'satu' unik."""
    return con.sql(f"""
        SELECT '{tabel}' AS tabel, '{kunci}' AS kunci,
               COUNT(*) AS baris,
               COUNT(DISTINCT {kunci}) AS kunci_unik,
               COUNT(*) - COUNT(DISTINCT {kunci}) AS kelebihan_baris
        FROM {tabel}
    """).df()


print("Siap. Tabel yang tersedia:")
print(con.sql("""SELECT table_schema || '.' || table_name AS tabel
                 FROM information_schema.tables ORDER BY 1""").df().to_string(index=False))


# %% [Insiden 2b] Langkah 1: pastikan gejalanya nyata
# Join transaksi mentah dengan masing-masing master, LEFT dan INNER.
hasil_2b = pd.concat([
    ukur_join("bronze.transactions", "bronze.customers", "customer_id", "LEFT"),
    ukur_join("bronze.transactions", "bronze.branches", "branch_id", "LEFT"),
    ukur_join("bronze.transactions", "bronze.customers", "customer_id", "INNER"),
    ukur_join("bronze.transactions", "bronze.branches", "branch_id", "INNER"),
])
print(hasil_2b.to_string(index=False))


# %% [Insiden 2b - Jawaban]
# Transaksi -> master adalah relasi many-to-one: satu transaksi hanya punya satu
# customer dan satu cabang. Jadi join yang benar TIDAK BOLEH mengubah jumlah baris.
#   - LEFT customers : 12.300 -> 12.489 (+189 baris, total amount naik ~431 juta)  -> ada fan-out
#   - LEFT branches  : 12.300 -> 12.300 (tidak berubah)                            -> aman
#   - INNER customers: 12.300 -> 12.409 (fan-out DAN transaksi tanpa pasangan dibuang)
#   - INNER branches : 12.300 -> 12.220 (-80, transaksi dengan branch_id tidak terdaftar dibuang)
# Gejala nyata, tapi baru ~1,5%, belum mendekati keluhan 10x.


# %% [Insiden 2c] Langkah 2: periksa sisi "satu" dari join
print(pd.concat([
    cek_keunikan("bronze.customers", "customer_id"),
    cek_keunikan("bronze.branches", "branch_id"),
]).to_string(index=False))

# Sebaran: satu kunci muncul berapa kali di master?
TABEL, KUNCI = "bronze.customers", "customer_id"
print(con.sql(f"""
    SELECT muncul, COUNT(*) AS jumlah_kunci
    FROM (SELECT {KUNCI}, COUNT(*) AS muncul FROM {TABEL} GROUP BY 1)
    GROUP BY 1 ORDER BY 1
""").df().to_string(index=False))

# Berapa transaksi yang menunjuk ke kunci yang muncul 0x, 1x, 2x di master?
print(con.sql("""
    WITH m AS (SELECT customer_id, COUNT(*) AS muncul
               FROM bronze.customers GROUP BY 1)
    SELECT COALESCE(m.muncul, 0) AS kunci_muncul_di_master,
           COUNT(*)              AS baris_transaksi
    FROM bronze.transactions t
    LEFT JOIN m USING (customer_id)
    GROUP BY 1 ORDER BY 1
""").df().to_string(index=False))


# %% [Insiden 2c - Jawaban] Kelebihan baris terbukti dari fan-out
# bronze.customers: 7.100 baris, 7.000 customer_id unik -> 100 kunci muncul 2x.
# bronze.branches : 30 baris, 30 unik -> aman.
#
# Hitungan LEFT JOIN:
#   kunci muncul 0x di master :     80 transaksi -> tetap     80 baris (LEFT JOIN tidak membuang)
#   kunci muncul 1x di master : 12.031 transaksi -> tetap 12.031 baris
#   kunci muncul 2x di master :    189 transaksi -> jadi     378 baris
#   Total                     : 12.300 transaksi ->      12.489 baris  (cocok persis dengan 2b)
#
# Kelebihan 189, bukan 100, karena 100 customer dobel itu punya 189 transaksi,
# dan setiap transaksinya ikut tergandakan.
#
# INNER JOIN (12.409) = dua efek yang saling menutupi:
#   12.300 + 189 (fan-out) - 80 (customer tidak terdaftar, dibuang) = 12.409
#   Selisih bersih terlihat kecil (+109), padahal ada 189 baris palsu DAN 80 transaksi hilang.


# %% [Insiden 2d] Langkah 3: telusuri satu contoh transaksi yang tergandakan
SEED = 1   # ganti angka ini untuk melihat contoh lain
contoh = con.sql(f"""
    WITH j AS (
      SELECT t.transaction_id, t._row_num AS baris_trx, t.customer_id, t.amount,
             c.customer_name, c.email, c._row_num AS baris_master
      FROM bronze.transactions t
      JOIN bronze.customers c USING (customer_id)
    ),
    -- satu baris transaksi (baris_trx) yang muncul lebih dari sekali setelah join
    ganda AS (SELECT baris_trx FROM j GROUP BY 1 HAVING COUNT(*) > 1)
    SELECT * FROM j
    WHERE baris_trx = (SELECT baris_trx FROM ganda
                       ORDER BY hash(baris_trx || '{SEED}') LIMIT 1)
""").df()
print(contoh.to_string(index=False))


# %% [Insiden 2d - Jawaban]
# Satu baris transaksi (baris_trx sama, transaction_id sama, amount sama) berubah
# menjadi dua baris karena customer_id-nya cocok dengan dua baris master.
# Yang berbeda hanya kolom dari master (email, baris_master).
# Akibatnya: kalau laporan menjumlahkan amount dari hasil join ini, nilai transaksi
# terhitung dua kali. Totalnya ikut membengkak walaupun tidak ada transaksi baru.


# %% [Insiden 2e] Langkah 4: uji hipotesis "naik sampai 10x"
# Hipotesis: tabel master dimuat ULANG setiap hari dengan append (tanpa dedup /
# tanpa ambil batch terakhir), lalu transaksi di-join ke tabel yang menumpuk itu.
# Simulasi: master di-append sebanyak n kali, untuk beberapa nilai n sekaligus.
DAFTAR_N_HARI = [1, 2, 5, 10]   # tambah/ubah angka di sini

con_sim = duckdb.connect()  # koneksi terpisah di memori, tidak menyentuh warehouse
con_sim.sql(f"ATTACH '{ROOT / 'warehouse.duckdb'}' AS wh (READ_ONLY)")

percobaan_2e = []
for n in DAFTAR_N_HARI:
    r = con_sim.sql(f"""
        WITH master_append AS (
            SELECT c.*, h AS hari_muat
            FROM wh.bronze.customers c, range({n}) r(h)
        )
        SELECT
          (SELECT COUNT(*) FROM wh.bronze.transactions) AS baris_transaksi,
          (SELECT COUNT(*) FROM wh.bronze.transactions t
             LEFT JOIN master_append m USING (customer_id)) AS baris_setelah_join
    """).df()
    r.insert(0, "N_HARI", n)
    percobaan_2e.append(r)
con_sim.close()

hasil_2e = pd.concat(percobaan_2e, ignore_index=True)
hasil_2e["rasio"] = (hasil_2e["baris_setelah_join"] / hasil_2e["baris_transaksi"]).round(2)
print(hasil_2e.to_string(index=False))


# %% [Insiden 2e - Jawaban]
#   N_HARI 1  ->  12.489 baris (1,02x)  = kondisi Bronze sekarang
#   N_HARI 2  ->  24.898 baris (2,02x)
#   N_HARI 5  ->  62.125 baris (5,05x)
#   N_HARI 10 -> 124.170 baris (10,10x) -> mendekati keluhan ~10x
# Rasio naik sejalan dengan jumlah muat ulang. Rasionya sedikit di atas N_HARI
# karena 189 transaksi milik customer dobel terlipat 2x lebih banyak:
#   baris = 80 + (12.031 x N) + (189 x 2 x N). Contoh N=10: 80 + 120.310 + 3.780 = 124.170.
#
# Status bukti: KONSISTEN DENGAN hipotesis, belum TERBUKTI. Kita tidak punya log
# pemuatan dari pipeline yang bermasalah. Data yang bisa memastikan: jumlah baris
# master per tanggal muat / _batch_id, dan riwayat run (apakah master di-append harian).
#
# Kenapa pipeline kita aman walau Bronze juga append?
#   sql/silver/01_customers.sql hanya membaca batch TERAKHIR
#   (WHERE _batch_id = MAX(_batch_id)), lalu menyisakan satu baris per customer_id
#   (ROW_NUMBER ... WHERE rn = 1). Baris yang konflik disimpan di silver.customers_conflict.


# %% [Insiden 2f] Langkah 5: periksa perbaikan di pipeline sendiri
print(pd.concat([
    cek_keunikan("silver.customers", "customer_id"),
    cek_keunikan("silver.branches", "branch_id"),
    cek_keunikan("gold.fact_transactions", "transaction_id"),
]).to_string(index=False))
print(con.sql("""
    SELECT (SELECT COUNT(*) FROM silver.transactions)     AS baris_silver,
           (SELECT COUNT(*) FROM gold.fact_transactions)  AS baris_gold
""").df().to_string(index=False))
# Transaksi yang FK-nya tidak terdaftar: hilang, atau masuk ke baris UNKNOWN (key -1)?
print(con.sql("""
    SELECT COUNT(*) FILTER (WHERE customer_key = -1) AS ke_customer_unknown,
           COUNT(*) FILTER (WHERE branch_key   = -1) AS ke_branch_unknown
    FROM gold.fact_transactions
""").df().to_string(index=False))


# %% [Insiden 2f - Jawaban]
# Silver dan Gold sama-sama 11.747 baris, dan setiap kunci unik. Yang membuatnya aman:
#   1. Dimensi unik: silver.customers dan silver.branches satu baris per kunci.
#   2. LEFT JOIN di sql/gold/02_facts.sql, jadi tidak ada transaksi yang dibuang.
#   3. Transaksi tanpa pasangan diarahkan ke baris UNKNOWN (key -1) lewat COALESCE,
#      bukan hilang. Jumlahnya ada di kolom ke_customer_unknown / ke_branch_unknown.
#   4. Quality check di sql/quality/02_checks.sql memastikan baris Gold = baris Silver.


# %% [Insiden 2 - Kesimpulan]
# Gejala   : baris dan total amount membengkak setelah transaksi di-join ke master.
# Penyebab : kunci customer_id di master tidak unik (100 kunci muncul 2x),
#            sehingga join menjadi many-to-many (fan-out).
# Bukti    : 80 + 12.031 + (189 x 2) = 12.489, cocok persis dengan hasil join (2b, 2c).
# Skala 10x: konsisten dengan master yang dimuat ulang harian secara append
#            (simulasi 10x muat = 10,10x, Sel 2e). Belum terbukti tanpa log run.
# Efek tersembunyi: INNER JOIN membuang 80 transaksi dan menutupi sebagian fan-out.
# Perbaikan: master dibaca batch terakhir + dedup satu baris per kunci di Silver,
#            LEFT JOIN + baris UNKNOWN di Gold, quality check jumlah baris Gold = Silver.
# Pencegahan: cek keunikan kunci dimensi dan cek jumlah baris sebelum/sesudah join
#            sebagai gerbang kualitas di setiap run.


# %% Tutup koneksi supaya warehouse.duckdb tidak terkunci untuk pipeline.py
con.close()
# %%
