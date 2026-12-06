"""
Keluhan Insiden 1:
Pipeline memakai incremental load berdasarkan updated_at.
Pengguna bisnis melaporkan:
- beberapa transaksi hilang di laporan
- muncul data dobel setelah pipeline di-retry
- total harian beda dengan sistem sumber
- ada transaksi yang datang terlambat setelah pipeline harian jalan
"""

# %% [Insiden 1a] Siapkan data: semua versi transaksi apa adanya
from datetime import timedelta
from pathlib import Path

import duckdb
import pandas as pd

ROOT = Path.cwd()
if ROOT.name == "scripts":
    ROOT = ROOT.parent

con = duckdb.connect(str(ROOT / "warehouse.duckdb"), read_only=True)
sumber = con.execute("""
    SELECT transaction_id, customer_id, branch_id, transaction_date,
           amount, transaction_status, updated_at
    FROM silver.transactions_typed
""").df()
con.close()

print("Jumlah baris (semua versi):", len(sumber))
print("Jumlah transaksi unik     :", sumber["transaction_id"].nunique())
print("Rentang transaction_date  :", sumber["transaction_date"].min(), "s/d", sumber["transaction_date"].max())
print("Rentang updated_at        :", sumber["updated_at"].min(), "s/d", sumber["updated_at"].max())

# %% [Insiden 1b] Kalau pipeline jalan setiap hari pukul 02.00, apa yang sudah ada di sistem sumber saat itu?
JAM_RUN = 2

waktu_run = sumber["transaction_date"].dt.normalize() + timedelta(days=1, hours=JAM_RUN)
sudah_final = sumber["updated_at"] <= waktu_run

print("Baris yang updated_at-nya SEBELUM run pukul 02.00 keesokan hari:", sudah_final.sum())
print("Baris yang updated_at-nya SESUDAH run itu                     :", (~sudah_final).sum())
print(f"Persentase yang masih berubah setelah run                     : {(~sudah_final).mean():.1%}")

# %% [Insiden 1c] Alat simulasi: jalankan pipeline harian dengan berbagai desain
def kebenaran(df):
    """Versi terbaru setiap transaksi: inilah yang seharusnya ada di laporan."""
    return df.sort_values("updated_at").drop_duplicates("transaction_id", keep="last")


def simulasikan(df, kolom_filter, lookback_hari, cara_tulis, hari_retry=None):
    """
    Putar ulang pipeline harian dari hari pertama sampai hari terakhir data.

    kolom_filter : "transaction_date" atau "updated_at", kolom yang dipakai memilih data tiap run
    lookback_hari: berapa hari ke belakang yang diambil setiap run (1 = hanya kemarin)
    cara_tulis   : "append" (tambah di bawah) atau "upsert" (perbarui kalau sudah ada)
    hari_retry   : tanggal (string) di mana run gagal setelah menulis lalu diulang, atau None

    ASUMSI: sebuah versi transaksi baru "terlihat" di sistem sumber pada waktu updated_at-nya.
    """
    hari_pertama = df["transaction_date"].min().normalize()
    hari_terakhir = df["updated_at"].max().normalize()
    laporan = df.iloc[0:0].copy()

    for hari in pd.date_range(hari_pertama, hari_terakhir, freq="D"):
        waktu_run = hari + timedelta(days=1, hours=JAM_RUN)
        terlihat = df[df["updated_at"] <= waktu_run]
        awal = hari - timedelta(days=lookback_hari - 1)
        akhir = hari + timedelta(days=1)
        batch = terlihat[(terlihat[kolom_filter] >= awal) & (terlihat[kolom_filter] < akhir)]

        jumlah_run = 2 if (hari_retry and hari == pd.Timestamp(hari_retry)) else 1
        for _ in range(jumlah_run):
            if cara_tulis == "append":
                laporan = pd.concat([laporan, batch])
            elif cara_tulis == "upsert":
                laporan = (pd.concat([laporan, batch])
                             .sort_values("updated_at")
                             .drop_duplicates("transaction_id", keep="last"))
    return laporan


def bandingkan(nama, laporan, benar):
    hilang = len(set(benar["transaction_id"]) - set(laporan["transaction_id"]))
    dobel = int(laporan["transaction_id"].duplicated().sum())
    terakhir = laporan.drop_duplicates("transaction_id", keep="last")
    cek = benar.merge(terakhir, on="transaction_id", suffixes=("", "_lap"))
    usang = int((cek["updated_at_lap"] < cek["updated_at"]).sum())
    return {
        "desain": nama,
        "baris_laporan": len(laporan),
        "transaksi_hilang": hilang,
        "baris_dobel": dobel,
        "versi_usang": usang,
        "selisih_total": round(float(laporan["amount"].sum() - benar["amount"].sum())),
    }

benar = kebenaran(sumber)
print("Alat simulasi siap. Kebenaran:", len(benar), "transaksi, total", f"{benar['amount'].sum():,.0f}")

# %% [Insiden 1d] Percobaan: ubah pengaturan, lalu bandingkan
hasil = [
    bandingkan("A. transaction_date, 1 hari, append",
               simulasikan(sumber, "transaction_date", 1, "append"), benar),
    bandingkan("B. updated_at, 1 hari, append, ada retry",
               simulasikan(sumber, "updated_at", 1, "append", hari_retry="2025-11-25"), benar),
    bandingkan("C. updated_at, 3 hari, upsert, ada retry",
               simulasikan(sumber, "updated_at", 3, "upsert", hari_retry="2025-11-25"), benar),
]
print(pd.DataFrame(hasil).to_string(index=False))

# %% [Insiden 1e] Percobaanku: ubah satu pengaturan dalam satu waktu
percobaan = [
    bandingkan("B tanpa retry",
               simulasikan(sumber, "updated_at", 1, "append"), benar),
    bandingkan("B dengan upsert",
               simulasikan(sumber, "updated_at", 1, "upsert", hari_retry="2025-11-25"), benar),
    bandingkan("C dengan lookback 1 hari",
               simulasikan(sumber, "updated_at", 1, "upsert", hari_retry="2025-11-25"), benar),
    bandingkan("A dengan upsert",
               simulasikan(sumber, "transaction_date", 1, "upsert"), benar),
]
print(pd.DataFrame(percobaan).to_string(index=False))

# %% [Insiden 1f] Kesimpulan
# Gejala 1: transaksi hilang 8.536 (total kurang ~20,9 M)
#   Penyebab: filter incremental memakai transaction_date
#   Bukti   : A dan A + upsert sama-sama hilang 8.536 (Sel 1d, 1e); 71,6% baris berubah setelah run (Sel 1b)
#   Perbaikan: filter memakai updated_at + watermark + lookback
#
# Gejala 2: baris dobel 300 (total lebih ~739 jt)
#   Penyebab: append menempelkan setiap versi transaksi
#   Bukti   : B tanpa retry dobel 300 = 300 ID berversi (Sel 4a profiling); 0 setelah upsert
#   Perbaikan: MERGE/upsert pada transaction_id, simpan updated_at terbesar
#
# Gejala 3: dobel tambahan 23 saat retry
#   Penyebab: retry + append tidak idempoten
#   Bukti   : B 323 vs B tanpa retry 300
#   Perbaikan: upsert (idempoten)
#
# Gejala 4: versi usang 60
#   Penyebab: append mengikuti urutan baris, bukan updated_at
#   Bukti   : tetap 60 tanpa retry; 0 setelah upsert
#
# Keputusan: hybrid = incremental harian (updated_at, lookback 3 hari, MERGE)
#            + rekonsiliasi/full reload berkala
# Batasan  : simulasi tidak memodelkan data terlambat datang, jadi lookback 3 hari
#            adalah nilai awal konservatif; ukur _ingested_at - updated_at di produksi

# %%
