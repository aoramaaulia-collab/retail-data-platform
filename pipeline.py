# %% [Bronze 1] Siapkan lokasi file dan koneksi database
import hashlib
import json
import os
import urllib.request
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path

import duckdb
import pandas as pd

ROOT = Path.cwd()
if ROOT.name == "scripts":
    ROOT = ROOT.parent

DB_PATH = ROOT / "warehouse.duckdb"

con = duckdb.connect(str(DB_PATH))
con.execute("CREATE SCHEMA IF NOT EXISTS bronze")
con.execute("CREATE SCHEMA IF NOT EXISTS ops")
print("Database:", DB_PATH)

# %% [Ops 1] Log run dan alert
# Setiap langkah (bronze, silver, gold, quality) dicatat di ops.run_log:
# kapan mulai, kapan selesai, sukses/gagal, dan pesan error.
# Setiap masalah dicatat di ops.alerts dan (opsional) dikirim ke webhook Slack/Teams.
RUN_ID = "R_" + datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S_%f")

con.execute("""
    CREATE TABLE IF NOT EXISTS ops.run_log (
        run_id      VARCHAR,
        step        VARCHAR,
        status      VARCHAR,
        started_at  TIMESTAMP,
        finished_at TIMESTAMP,
        duration_s  DOUBLE,
        message     VARCHAR
    )
""")
con.execute("""
    CREATE TABLE IF NOT EXISTS ops.alerts (
        run_id     VARCHAR,
        level      VARCHAR,
        kind       VARCHAR,
        message    VARCHAR,
        created_at TIMESTAMP
    )
""")


def kirim_alert(level, jenis, pesan):
    """Catat alert, tampilkan, dan kirim ke webhook bila ALERT_WEBHOOK_URL diisi."""
    con.execute("INSERT INTO ops.alerts VALUES (?, ?, ?, ?, now())", [RUN_ID, level, jenis, pesan])
    print(f"[ALERT {level}] {jenis}: {pesan}")
    url = os.environ.get("ALERT_WEBHOOK_URL")
    if url:
        try:
            req = urllib.request.Request(
                url, data=json.dumps({"text": f"[{level}] {jenis}: {pesan}"}).encode(),
                headers={"Content-Type": "application/json"})
            urllib.request.urlopen(req, timeout=10)
        except Exception as e:
            print("Gagal mengirim ke webhook:", e)


@contextmanager
def langkah(nama):
    """Bungkus satu langkah pipeline: catat SUCCESS/FAILED, kirim alert bila gagal."""
    mulai = datetime.now()

    def catat(status, pesan):
        selesai = datetime.now()
        con.execute("INSERT INTO ops.run_log VALUES (?, ?, ?, ?, ?, ?, ?)",
                    [RUN_ID, nama, status, mulai, selesai,
                     (selesai - mulai).total_seconds(), pesan[:500]])
    try:
        yield
    except Exception as e:
        catat("FAILED", f"{type(e).__name__}: {e}")
        kirim_alert("CRITICAL", f"run_failed:{nama}", f"{type(e).__name__}: {e}")
        raise
    else:
        catat("SUCCESS", "")
        print(f"[{RUN_ID}] langkah {nama}: SUCCESS")

print("Run:", RUN_ID)

# %% [Bronze 2] Catatan file yang sudah pernah dimuat
con.execute("""
    CREATE TABLE IF NOT EXISTS ops.file_registry (
        file_hash   VARCHAR,
        source_file VARCHAR,
        batch_id    VARCHAR,
        rows_loaded INTEGER,
        loaded_at   TIMESTAMP
    )
""")

def hitung_hash(path):
    """Sidik jari isi file. Isi sama -> hash sama, walau nama file diganti."""
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()

for f in sorted((ROOT / "raw").glob("*.xlsx")):
    if not f.name.startswith("~$"):
        print(f"Hash {f.name}:", hitung_hash(f)[:16], "...")

# %% [Bronze 2b] Kontrak skema: kolom WAJIB per sheet
# Kolom wajib hilang  -> pipeline BERHENTI sebelum memuat apa pun (breaking change).
# Kolom baru muncul   -> DITERIMA, ditambahkan ke Bronze, dan dicatat (additive change).
KONTRAK = {
    "transactions": ["transaction_id", "customer_id", "branch_id", "transaction_date",
                     "amount", "currency", "transaction_status", "updated_at"],
    "customers":    ["customer_id"],
    "branches":     ["branch_id", "branch_status", "opening_date"],
}

con.execute("""
    CREATE TABLE IF NOT EXISTS ops.schema_changes (
        batch_id    VARCHAR,
        sheet       VARCHAR,
        column_name VARCHAR,
        change_type VARCHAR,
        detected_at TIMESTAMP
    )
""")


class SkemaRusak(Exception):
    """Dilempar saat kolom wajib tidak ada di file sumber."""


def cek_kolom_wajib(sheet, df, path):
    hilang = [k for k in KONTRAK[sheet] if k not in df.columns]
    if hilang:
        raise SkemaRusak(
            f"File {Path(path).name}, sheet '{sheet}': kolom WAJIB hilang {hilang}. "
            f"Kolom yang ada di file: {list(df.columns)}. "
            f"Tidak ada data yang dimuat. Cek rilis sistem sumber / mapping kolom."
        )


def tambah_kolom_baru(con, sheet, df, batch_id):
    """Kolom di file yang belum ada di tabel Bronze ditambahkan (VARCHAR) dan dicatat."""
    ada_tabel = con.execute(
        "SELECT 1 FROM information_schema.tables "
        "WHERE table_schema = 'bronze' AND table_name = ?", [sheet]).fetchone()
    if not ada_tabel:
        return []
    kolom_tabel = {r[0] for r in con.execute(
        "SELECT column_name FROM information_schema.columns "
        "WHERE table_schema = 'bronze' AND table_name = ?", [sheet]).fetchall()}
    baru = [k for k in df.columns if k not in kolom_tabel]
    for k in baru:
        con.execute(f'ALTER TABLE bronze.{sheet} ADD COLUMN "{k}" VARCHAR')
        con.execute("INSERT INTO ops.schema_changes VALUES (?, ?, ?, 'ADDED', now())",
                    [batch_id, sheet, k])
    return baru

print("Kontrak skema siap:", {s: len(k) for s, k in KONTRAK.items()}, "kolom wajib")

# %% [Bronze 3] Muat ketiga sheet ke Bronze apa adanya
SHEETS = ["transactions", "customers", "branches"]

def muat_bronze(con, path):
    file_hash = hitung_hash(path)
    sudah = con.execute(
        "SELECT batch_id FROM ops.file_registry WHERE file_hash = ?", [file_hash]
    ).fetchone()
    if sudah:
        print(f"{Path(path).name} sudah pernah dimuat (batch {sudah[0]}). Dilewati agar tidak dobel.")
        return None

 
    #    tidak ada sheet lain yang terlanjur masuk (tidak ada muatan setengah jadi).
    data = {s: pd.read_excel(path, sheet_name=s, dtype=str) for s in SHEETS}
    for sheet, df in data.items():
        cek_kolom_wajib(sheet, df, path)

    batch_id = "B_" + datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S_%f")
    waktu_muat = datetime.now(timezone.utc).replace(tzinfo=None)
    total = 0

    # 2) Baru muat. Kolom baru ditambahkan ke tabel sebelum INSERT.
    for sheet, df in data.items():
        df = df.copy()
        df["_row_num"] = range(1, len(df) + 1)
        df["_source_file"] = f"{Path(path).name}#{sheet}"
        df["_batch_id"] = batch_id
        df["_ingested_at"] = waktu_muat

        baru = tambah_kolom_baru(con, sheet, df, batch_id)
        if baru:
            print(f"{sheet}: kolom baru diterima dan dicatat -> {baru}")

        con.register("data_baru", df)
        ada = con.execute(
            "SELECT 1 FROM information_schema.tables "
            "WHERE table_schema = 'bronze' AND table_name = ?", [sheet]
        ).fetchone()
        if ada:
            con.execute(f"INSERT INTO bronze.{sheet} BY NAME SELECT * FROM data_baru")
        else:
            con.execute(f"CREATE TABLE bronze.{sheet} AS SELECT * FROM data_baru")
        con.unregister("data_baru")

        print(f"{sheet:<13}: {len(df):>6} baris dimuat")
        total += len(df)

    con.execute(
        "INSERT INTO ops.file_registry VALUES (?, ?, ?, ?, ?)",
        [file_hash, Path(path).name, batch_id, total, waktu_muat],
    )
    print(f"Batch {batch_id} selesai, total {total} baris")
    return batch_id

# Incremental per file: semua file di raw/ dicek, hanya file yang BELUM tercatat yang dimuat.
# File yang terlambat datang cukup diletakkan di raw/, run berikutnya akan memuatnya.
FILE_MASUK = sorted(f for f in (ROOT / "raw").glob("*.xlsx") if not f.name.startswith("~$"))
BATCH_RUN_INI = []
with langkah("bronze"):
    for f in FILE_MASUK:
        b = muat_bronze(con, f)
        if b:
            BATCH_RUN_INI.append(b)
print("Batch baru di run ini:", BATCH_RUN_INI or "tidak ada")

# %% [Bronze 4] Periksa hasilnya
for sheet in SHEETS:
    n = con.execute(f"SELECT COUNT(*) FROM bronze.{sheet}").fetchone()[0]
    print(f"bronze.{sheet:<13}: {n} baris")

print("\nContoh isi bronze.transactions (kolom metadata):")
print(con.execute(
    "SELECT transaction_id, amount, _row_num, _source_file, _batch_id, _ingested_at "
    "FROM bronze.transactions LIMIT 3"
).df().to_string(index=False))

print("\nTipe kolom bronze.transactions:")
print(con.execute(
    "SELECT column_name, data_type FROM information_schema.columns "
    "WHERE table_schema = 'bronze' AND table_name = 'transactions'"
).df().to_string(index=False))

print("\nops.file_registry:")
print(con.execute("SELECT source_file, batch_id, rows_loaded, loaded_at FROM ops.file_registry").df().to_string(index=False))

# %% [Silver 1] Jalankan semua file SQL di sql/silver secara berurutan
# Transaksi diproses INCREMENTAL (lihat sql/silver/03_transactions.sql).
# Semua langkah Silver dalam satu transaksi database: gagal di tengah = tidak ada
# perubahan setengah jadi, dan batch tidak dianggap sudah diproses (aman di-retry).
con.execute("CREATE SCHEMA IF NOT EXISTS silver")
con.execute("""
    CREATE TABLE IF NOT EXISTS ops.silver_processed_batches (
        batch_id     VARCHAR,
        processed_at TIMESTAMP
    )
""")
# Warehouse versi lama menyimpan transactions_typed sebagai TABLE; sekarang VIEW.
if con.execute("""SELECT 1 FROM information_schema.tables WHERE table_schema = 'silver'
                  AND table_name = 'transactions_typed' AND table_type = 'BASE TABLE'""").fetchone():
    con.execute("DROP TABLE silver.transactions_typed")

with langkah("silver"):
    con.execute("BEGIN TRANSACTION")
    try:
        for file_sql in sorted((ROOT / "sql" / "silver").glob("*.sql")):
            con.execute(file_sql.read_text())
            print("Selesai:", file_sql.name)
        n_kunci = con.execute("SELECT COUNT(*) FROM _keys").fetchone()[0]
        con.execute("COMMIT")
    except Exception:
        con.execute("ROLLBACK")
        raise
print("Transaksi yang diproses ulang di run ini:", n_kunci)

# %% [Silver 2] Periksa hasil Silver
print("=== Jumlah baris ===")
for tabel in ["bronze.transactions", "silver.transactions_superseded",
              "silver.transactions_rejected", "silver.transactions",
              "bronze.customers", "silver.customers_conflict", "silver.customers",
              "bronze.branches", "silver.branches"]:
    n = con.execute(f"SELECT COUNT(*) FROM {tabel}").fetchone()[0]
    print(f"{tabel:<32}: {n:>6}")

print("\n=== Alasan penolakan transaksi ===")
print(con.execute("""
    SELECT reject_reason, COUNT(*) AS jumlah
    FROM silver.transactions_rejected GROUP BY 1 ORDER BY 2 DESC
""").df().to_string(index=False))

print("\n=== Transaksi yang ditandai (flag) ===")
print(con.execute("""
    SELECT
        COUNT(*) FILTER (WHERE is_unknown_customer)    AS customer_tidak_terdaftar,
        COUNT(*) FILTER (WHERE is_unknown_branch)      AS branch_tidak_terdaftar,
        COUNT(*) FILTER (WHERE is_branch_inactive)     AS cabang_inactive,
        COUNT(*) FILTER (WHERE is_before_branch_open)  AS sebelum_cabang_buka,
        COUNT(*) FILTER (WHERE is_customer_conflict)   AS customer_konflik
    FROM silver.transactions
""").df().to_string(index=False))

print("\n=== Rekonsiliasi ===")
b, s, r, o = con.execute("""
    SELECT (SELECT COUNT(*) FROM bronze.transactions),
           (SELECT COUNT(*) FROM silver.transactions),
           (SELECT COUNT(*) FROM silver.transactions_rejected),
           (SELECT COUNT(*) FROM silver.transactions_superseded)
""").fetchone()
print(f"Bronze {b} = Silver {s} + ditolak {r} + versi lama {o} = {s + r + o}")
print("Cocok" if b == s + r + o else "TIDAK COCOK, periksa lagi")
print("transaction_id unik di Silver:",
      con.execute("SELECT COUNT(*) = COUNT(DISTINCT transaction_id) FROM silver.transactions").fetchone()[0])


for file_sql in sorted((ROOT / "sql" / "silver").glob("*.sql")):
    isi = file_sql.read_text()
    print(f"{file_sql.name}: {len(isi)} karakter, {isi.count('CREATE')} perintah CREATE")


# %% [Gold 1] Jalankan semua file SQL di sql/gold secara berurutan
con.execute("CREATE SCHEMA IF NOT EXISTS gold")

with langkah("gold"):
    for file_sql in sorted((ROOT / "sql" / "gold").glob("*.sql")):
        con.execute(file_sql.read_text())
        print("Selesai:", file_sql.name)

# %% [Gold 2] Lihat hasil Gold
for tabel in ["gold.dim_customer", "gold.dim_branch", "gold.dim_date",
              "gold.fact_transactions", "gold.agg_daily_branch"]:
    n = con.execute(f"SELECT COUNT(*) FROM {tabel}").fetchone()[0]
    print(f"{tabel:<24}: {n:>6} baris")

print("\nContoh fact_transactions:")
print(con.execute("""
    SELECT transaction_id, date_key, customer_key, branch_key, amount, currency, transaction_status
    FROM gold.fact_transactions LIMIT 5
""").df().to_string(index=False))

print("\nTotal per cabang (5 terbesar, mata uang dipisah):")
print(con.execute("""
    SELECT branch_name, currency,
           SUM(txn_count) AS jumlah_transaksi,
           SUM(total_amount_success) AS total_success
    FROM gold.agg_daily_branch
    GROUP BY ALL ORDER BY total_success DESC LIMIT 5
""").df().to_string(index=False))

# %% [Quality 1] Jalankan cek kualitas dan gerbang publikasi
con.execute("CREATE SCHEMA IF NOT EXISTS quality")

with langkah("quality"):
    for file_sql in sorted((ROOT / "sql" / "quality").glob("*.sql")):
        con.execute(file_sql.read_text())
        print("Selesai:", file_sql.name)

    cek = con.execute("""
        SELECT check_name, expected, actual, expected = actual AS lolos
        FROM quality.checks
    """).df()
    print("\n=== Gerbang kualitas ===")
    print(cek.to_string(index=False))

    if not cek["lolos"].all():
        gagal = cek.loc[~cek["lolos"], "check_name"].tolist()
        raise RuntimeError(f"Quality gate gagal, Gold TIDAK dipublikasikan: {gagal}")

    print("\nSemua cek lolos. Gold boleh dipublikasikan.")
    (ROOT / "output").mkdir(exist_ok=True)
    for tabel in ["gold.agg_daily_branch", "quality.dq_log", "quality.checks",
                  "silver.transactions_rejected", "silver.customers_conflict"]:
        tujuan = ROOT / "output" / f"{tabel.replace('.', '__')}.csv"
        con.execute(f"COPY {tabel} TO '{tujuan}' (HEADER)")
        print("Diekspor:", tujuan.name)

# %% [Quality 2] Log kualitas data: ke mana saja baris pergi?
print(con.execute("SELECT table_name, rule, action, rows_affected FROM quality.dq_log").df().to_string(index=False))

# %% [Monitor 1] Cek kesegaran data, volume, dan perubahan skema
# Aturan diagnosis sama dengan scripts/05_insiden4.py.
SLA_JAM = 24          # data Gold dianggap basi bila lebih tua dari ini
JADWAL_FILE_JAM = 24  # sumber dijanjikan mengirim file setiap 24 jam

data_gold = con.execute("SELECT MAX(updated_at) FROM gold.fact_transactions").fetchone()[0]
data_bronze = con.execute(
    "SELECT MAX(TRY_CAST(updated_at AS TIMESTAMP)) FROM bronze.transactions").fetchone()[0]
terdaftar = {r[0] for r in con.execute("SELECT file_hash FROM ops.file_registry").fetchall()}
file_belum_dimuat = [f.name for f in FILE_MASUK if hitung_hash(f) not in terdaftar]

# Dataset studi kasus ini statis (data terakhir Juni 2026), jadi waktu acuan disimulasikan
# 6 jam setelah data terakhir. Di produksi: WAKTU_ACUAN = datetime.now()
WAKTU_ACUAN = data_gold + timedelta(hours=6)

umur_gold = (WAKTU_ACUAN - data_gold).total_seconds() / 3600
if umur_gold <= SLA_JAM:
    print(f"Freshness SEHAT: data Gold berumur {umur_gold:.0f} jam (SLA {SLA_JAM} jam)")
elif file_belum_dimuat:
    kirim_alert("CRITICAL", "freshness:pipeline_ingest", f"file tiba tapi belum dimuat: {file_belum_dimuat}")
elif data_bronze > data_gold:
    kirim_alert("CRITICAL", "freshness:pipeline_transform", "Bronze lebih baru dari Gold")
else:
    kirim_alert("WARNING", "freshness:source", f"data Gold berumur {umur_gold:.0f} jam, tidak ada data baru dari sumber")

# Volume: baris batch baru dibanding median batch sebelumnya (turun > 50% = curiga)
for b in BATCH_RUN_INI:
    n_baru, median_lalu = con.execute("""
        SELECT (SELECT COUNT(*) FROM bronze.transactions WHERE _batch_id = ?),
               (SELECT MEDIAN(n) FROM (SELECT COUNT(*) AS n FROM bronze.transactions
                                       WHERE _batch_id <> ? GROUP BY _batch_id))
    """, [b, b]).fetchone()
    if median_lalu and n_baru < 0.5 * median_lalu:
        kirim_alert("WARNING", "volume_drop", f"batch {b}: {n_baru} baris, median sebelumnya {median_lalu:.0f}")
    else:
        print(f"Volume batch {b}: {n_baru} baris (median sebelumnya: {median_lalu})")

# Perubahan skema yang diterima di run ini
for sheet, kolom in con.execute(
        "SELECT sheet, column_name FROM ops.schema_changes WHERE batch_id IN (SELECT UNNEST(?))",
        [BATCH_RUN_INI or [""]]).fetchall():
    kirim_alert("INFO", "schema_added_column", f"{sheet}.{kolom} ditambahkan ke Bronze")

# %% [Monitor 2] Ringkasan run
print(con.execute("""
    SELECT step, status, ROUND(duration_s, 2) AS detik, message
    FROM ops.run_log WHERE run_id = ? ORDER BY started_at
""", [RUN_ID]).df().to_string(index=False))
alert_run = con.execute("SELECT level, kind, message FROM ops.alerts WHERE run_id = ?", [RUN_ID]).df()
print("\nAlert di run ini:")
print(alert_run.to_string(index=False) if len(alert_run) else "tidak ada")


# %% [Selesai] Tutup koneksi supaya warehouse.duckdb tidak terkunci
con.close()


