# %% [Insiden 3a] Siapkan "laboratorium": salinan warehouse + versi file baru
# Keluhan: setelah sistem sumber merilis versi baru, pipeline gagal
# (atau terlihat berhasil tapi datanya aneh).
# Kita TIDAK menyentuh warehouse.duckdb asli. Semua percobaan di salinan.
import hashlib
import shutil
import tempfile
from datetime import datetime, timezone
from pathlib import Path

import duckdb
import pandas as pd

ROOT = Path.cwd()
if ROOT.name == "scripts":
    ROOT = ROOT.parent
FILE_SUMBER = ROOT / "raw" / "study_case.xlsx"
SHEETS = ["transactions", "customers", "branches"]
LAB = Path(tempfile.mkdtemp(prefix="lab_insiden3_"))

sheets_asli = {s: pd.read_excel(FILE_SUMBER, sheet_name=s, dtype=str) for s in SHEETS}
print("Lab:", LAB)
print("Kolom transactions saat ini:", list(sheets_asli["transactions"].columns))


def muat_bronze_sim(con, sheets, nama_file):
    """Tiruan PERSIS logika muat_bronze di pipeline.py (Bronze 3),
    tapi sumbernya dataframe, bukan file Excel."""
    isi = "".join(df.to_csv(index=False) for df in sheets.values())
    file_hash = hashlib.sha256(isi.encode()).hexdigest()
    if con.execute("SELECT 1 FROM ops.file_registry WHERE file_hash = ?", [file_hash]).fetchone():
        return "dilewati (hash sudah ada)"
    batch_id = "B_SIM_" + nama_file
    waktu_muat = datetime.now(timezone.utc).replace(tzinfo=None)
    total = 0
    for sheet in SHEETS:
        df = sheets[sheet].copy()
        df["_row_num"] = range(1, len(df) + 1)
        df["_source_file"] = f"{nama_file}#{sheet}"
        df["_batch_id"] = batch_id
        df["_ingested_at"] = waktu_muat
        con.register("data_baru", df)
        con.execute(f"INSERT INTO bronze.{sheet} BY NAME SELECT * FROM data_baru")
        con.unregister("data_baru")
        total += len(df)
    con.execute("INSERT INTO ops.file_registry VALUES (?, ?, ?, ?, ?)",
                [file_hash, nama_file, batch_id, total, waktu_muat])
    return f"berhasil, batch {batch_id}"


def jalankan_percobaan(nama, ubah_transaksi, pemuat=None):
    """1) salin warehouse, 2) buat file versi baru, 3) muat Bronze, 4) jalankan Silver,
    5) catat apa yang terjadi di setiap langkah."""
    db = LAB / f"{nama}.duckdb"
    shutil.copy(ROOT / "warehouse.duckdb", db)
    con = duckdb.connect(str(db))
    sheets = dict(sheets_asli)
    sheets["transactions"] = ubah_transaksi(sheets_asli["transactions"].copy())
    catatan = {"percobaan": nama}

    try:
        catatan["bronze"] = (pemuat or muat_bronze_sim)(con, sheets, nama)
    except Exception as e:
        catatan["bronze"] = "GAGAL: " + str(e).splitlines()[0][:90]

    batch = "B_SIM_" + nama
    catatan["baris_bronze_batch_baru"] = con.execute(
        "SELECT COUNT(*) FROM bronze.transactions WHERE _batch_id = ?", [batch]).fetchone()[0]
    catatan["amount_kosong_batch_baru"] = con.execute(
        "SELECT COUNT(*) FROM bronze.transactions WHERE _batch_id = ? AND amount IS NULL",
        [batch]).fetchone()[0]

    try:
        for f in sorted((ROOT / "sql" / "silver").glob("*.sql")):
            con.execute(f.read_text())
        catatan["silver"] = "berhasil"
        catatan["baris_silver"] = con.execute("SELECT COUNT(*) FROM silver.transactions").fetchone()[0]
    except Exception as e:
        catatan["silver"] = "GAGAL: " + str(e).splitlines()[0][:90]
        catatan["baris_silver"] = None
    con.close()
    return catatan


# %% [Insiden 3b] Percobaan: apa yang terjadi kalau struktur file berubah?
# Setiap percobaan meniru SATU jenis perubahan dari sistem sumber.
# Tambah/ubah percobaan sendiri di daftar ini.
percobaan_3b = [
    jalankan_percobaan("normal_file_baru",
                       lambda d: d.iloc[::-1].reset_index(drop=True)),   # isi sama, urutan baris beda
    jalankan_percobaan("kolom_baru",
                       lambda d: d.assign(loyalty_points="0")),
    jalankan_percobaan("ganti_nama_kolom",
                       lambda d: d.rename(columns={"amount": "amount_idr"})),
    jalankan_percobaan("kolom_hilang",
                       lambda d: d.drop(columns="amount")),
]
pd.set_option("display.width", 250)
print(pd.DataFrame(percobaan_3b).to_string(index=False))


# %% [Insiden 3c] Telusuri satu percobaan: kenapa Silver berubah?
PERCOBAAN = "kolom_hilang"   # ganti dengan nama percobaan lain untuk membandingkan
con_lab = duckdb.connect(str(LAB / f"{PERCOBAAN}.duckdb"), read_only=True)
print(f"=== {PERCOBAAN}: transaksi yang DITOLAK Silver, per alasan dan batch ===")
print(con_lab.sql("""
    SELECT reject_reason, _batch_id, COUNT(*) AS jumlah
    FROM silver.transactions_rejected GROUP BY 1, 2 ORDER BY 1, 2
""").df().to_string(index=False))
print(f"\n=== {PERCOBAAN}: versi yang DIKALAHKAN (superseded), per batch ===")
print(con_lab.sql("""
    SELECT _batch_id, COUNT(*) AS jumlah
    FROM silver.transactions_superseded GROUP BY 1 ORDER BY 1
""").df().to_string(index=False))
con_lab.close()


# %% [Insiden 3d] Ulangi percobaan 3b, kali ini DENGAN kontrak skema
# Logika di bawah meniru Bronze 2b + Bronze 3 versi baru di pipeline.py.
KONTRAK = {
    "transactions": ["transaction_id", "customer_id", "branch_id", "transaction_date",
                     "amount", "currency", "transaction_status", "updated_at"],
    "customers":    ["customer_id"],
    "branches":     ["branch_id", "branch_status", "opening_date"],
}


def muat_bronze_kontrak_sim(con, sheets, nama_file):
    # 1) cek kolom wajib semua sheet dulu
    for sheet, df in sheets.items():
        hilang = [k for k in KONTRAK[sheet] if k not in df.columns]
        if hilang:
            raise Exception(f"kolom WAJIB hilang di '{sheet}': {hilang}")
    # 2) tambahkan kolom baru ke tabel Bronze, lalu muat seperti biasa
    baru_semua = []
    for sheet, df in sheets.items():
        kolom_tabel = {r[0] for r in con.execute(
            "SELECT column_name FROM information_schema.columns "
            "WHERE table_schema = 'bronze' AND table_name = ?", [sheet]).fetchall()}
        for k in [k for k in df.columns if k not in kolom_tabel]:
            con.execute(f'ALTER TABLE bronze.{sheet} ADD COLUMN "{k}" VARCHAR')
            baru_semua.append(f"{sheet}.{k}")
    hasil = muat_bronze_sim(con, sheets, nama_file)
    return hasil + (f"; kolom baru dicatat {baru_semua}" if baru_semua else "")


percobaan_3d = [
    jalankan_percobaan("normal_file_baru", lambda d: d.iloc[::-1].reset_index(drop=True),
                       muat_bronze_kontrak_sim),
    jalankan_percobaan("kolom_baru", lambda d: d.assign(loyalty_points="0"),
                       muat_bronze_kontrak_sim),
    jalankan_percobaan("ganti_nama_kolom", lambda d: d.rename(columns={"amount": "amount_idr"}),
                       muat_bronze_kontrak_sim),
    jalankan_percobaan("kolom_hilang", lambda d: d.drop(columns="amount"),
                       muat_bronze_kontrak_sim),
]
print(pd.DataFrame(percobaan_3d).to_string(index=False))


# %% [Insiden 3 - Jawaban percobaan 3b dan 3c]
# kolom_baru       : Bronze GAGAL (Binder Error). Aman (data lama utuh), tapi terlalu ketat:
#                    kolom tambahan tidak merusak apa pun, seharusnya diterima.
# ganti_nama_kolom : Bronze GAGAL. Benar untuk berhenti, tapi pesan error hanya menyebut
#                    kolom asing 'amount_idr', tidak menyebut kolom wajib 'amount' yang hilang.
# kolom_hilang     : Bronze "berhasil" (INSERT BY NAME mengisi amount dengan NULL),
#                    Silver = 0 tanpa error. Paling berbahaya: gagal diam-diam.
#
# Rantai penyebab kolom_hilang (Sel 3c), 24.600 baris Bronze:
#   batch lama : 12.300 superseded (kalah oleh batch baru: updated_at sama, _ingested_at lebih baru)
#   batch baru :    300 superseded (versi lama dari 300 transaksi berversi)
#                12.000 ditolak amount_null
#   lolos      :      0
# Data yang benar tidak dihapus, tapi DIKALAHKAN oleh data rusak yang datang belakangan.


# %% [Insiden 3 - Jawaban percobaan 3d]
# Dengan kontrak skema:
#   kolom_baru       : diterima, kolom loyalty_points ditambahkan ke Bronze dan dicatat,
#                      Silver tetap 11.747 (Silver memilih kolom secara eksplisit).
#   ganti_nama_kolom : berhenti dengan pesan jelas "kolom WAJIB hilang: ['amount']".
#   kolom_hilang     : sekarang juga BERHENTI (sebelumnya lolos diam-diam). Data lama aman.
# Kontrol (normal_file_baru) tidak berubah: 11.747.


# %% [Insiden 3 - Kesimpulan]
# Gejala   : setelah rilis baru sistem sumber, pipeline gagal, atau berhasil tapi data kosong.
# Penyebab : tidak ada kontrak skema. INSERT BY NAME (1) menolak kolom tambahan yang aman,
#            (2) diam-diam mengisi NULL untuk kolom wajib yang hilang. Silver lalu memilih
#            batch rusak sebagai "versi terbaru" sehingga data benar dikalahkan.
# Bukti    : percobaan 3b (4 skenario) dan penelusuran 3c (12.300 + 300 superseded,
#            12.000 ditolak amount_null, 0 lolos).
# Perbaikan: kontrak skema di pipeline.py (Bronze 2b + Bronze 3):
#            - kolom wajib dicek untuk SEMUA sheet sebelum memuat apa pun
#            - breaking change -> berhenti dengan pesan yang menyebut kolom yang hilang
#            - additive change -> diterima, ALTER TABLE ADD COLUMN, dicatat di ops.schema_changes
#            Terbukti di percobaan 3d.
# Pemulihan kalau data rusak sudah terlanjur masuk: hapus batch rusak dari Bronze
#            (DELETE WHERE _batch_id = ...), lalu jalankan ulang Silver dan Gold.
# Pencegahan: kesepakatan data contract dengan tim sumber (pemberitahuan sebelum rilis),
#            alert saat run gagal dan saat ada kolom baru, cek jumlah baris Silver vs run sebelumnya.