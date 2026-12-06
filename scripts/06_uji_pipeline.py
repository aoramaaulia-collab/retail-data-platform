# %% [Uji 1] Siapkan laboratorium: salinan proyek di folder sementara
# Tujuan: membuktikan fitur pipeline.py BENAR-BENAR bekerja, tanpa menyentuh proyek asli:
#   - incremental per file + MERGE per transaksi
#   - late-arriving data (update yang datang di file berikutnya)
#   - retry aman (idempoten)
#   - kontrak skema menghentikan file rusak, tercatat di run_log + alert
#   - hasil incremental (beberapa run) SAMA dengan full load (satu run dari nol)
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

import duckdb
import pandas as pd

ROOT = Path.cwd()
if ROOT.name == "scripts":
    ROOT = ROOT.parent
LAB = Path(tempfile.mkdtemp(prefix="lab_uji_pipeline_"))
ABAIKAN = shutil.ignore_patterns(".venv", ".git", "warehouse.duckdb*", "output", "~$*", "__pycache__")


def buat_proyek(nama):
    tujuan = LAB / nama
    shutil.copytree(ROOT, tujuan, ignore=ABAIKAN)
    return tujuan


def jalankan(proyek, label):
    """Jalankan pipeline.py sebagai script (seperti scheduler menjalankannya)."""
    r = subprocess.run([sys.executable, "pipeline.py"], cwd=proyek, capture_output=True, text=True)
    con = duckdb.connect(str(proyek / "warehouse.duckdb"), read_only=True)
    run_id = con.execute("SELECT MAX(run_id) FROM ops.run_log").fetchone()[0]
    status = con.execute("SELECT string_agg(step || '=' || status, ', ' ORDER BY started_at) "
                         "FROM ops.run_log WHERE run_id = ?", [run_id]).fetchone()[0]
    alert = con.execute("SELECT string_agg(level || ' ' || kind, '; ') FROM ops.alerts "
                        "WHERE run_id = ?", [run_id]).fetchone()[0]
    hasil = {
        "langkah": label,
        "exit_code": r.returncode,
        "status_run": status,
        "alert": alert or "-",
        "baris_bronze": con.execute("SELECT COUNT(*) FROM bronze.transactions").fetchone()[0],
        "baris_silver": con.execute("SELECT COUNT(*) FROM silver.transactions").fetchone()[0],
        "total_silver": con.execute("SELECT CAST(SUM(amount) AS BIGINT) FROM silver.transactions").fetchone()[0],
    }
    con.close()
    return hasil


def tulis_file(proyek, nama_file, transaksi):
    """File harian baru: sheet transactions berisi data yang diberikan, master tetap."""
    asli = proyek / "raw" / "study_case.xlsx"
    with pd.ExcelWriter(proyek / "raw" / nama_file) as w:
        transaksi.to_excel(w, sheet_name="transactions", index=False)
        for s in ["customers", "branches"]:
            pd.read_excel(asli, sheet_name=s, dtype=str).to_excel(w, sheet_name=s, index=False)


trx_asli = pd.read_excel(ROOT / "raw" / "study_case.xlsx", sheet_name="transactions", dtype=str)

# File hari berikutnya: 50 transaksi lama diperbarui (late update) + 5 transaksi baru
N_UPDATE, N_BARU = 50, 5
update_telat = trx_asli.iloc[:N_UPDATE].copy()
update_telat["amount"] = "1000000"
update_telat["updated_at"] = "2026-06-09 10:00:00"
transaksi_baru = trx_asli.iloc[:N_BARU].copy()
transaksi_baru["transaction_id"] = [f"TXBARU{i:02d}" for i in range(N_BARU)]
file_hari_2 = pd.concat([update_telat, transaksi_baru], ignore_index=True)
print("Lab:", LAB)


# %% [Uji 2] Skenario incremental: beberapa run berturut-turut di proyek yang sama
inc = buat_proyek("incremental")
hasil_uji = [jalankan(inc, "1. run pertama (file awal)")]

tulis_file(inc, "z_hari_2.xlsx", file_hari_2)
hasil_uji.append(jalankan(inc, f"2. file hari 2 ({N_UPDATE} update telat + {N_BARU} baru)"))

hasil_uji.append(jalankan(inc, "3. retry (tidak ada file baru)"))

rusak = trx_asli.iloc[:10].drop(columns="amount")
tulis_file(inc, "z_hari_3_rusak.xlsx", rusak)
hasil_uji.append(jalankan(inc, "4. file rusak (kolom amount hilang)"))
(inc / "raw" / "z_hari_3_rusak.xlsx").unlink()          # file rusak disingkirkan
hasil_uji.append(jalankan(inc, "5. run ulang setelah file rusak disingkirkan"))

pd.set_option("display.width", 250)
pd.set_option("display.max_colwidth", 70)
print(pd.DataFrame(hasil_uji).to_string(index=False))


# %% [Uji 3] Pembanding: full load dari nol dengan file yang sama
full = buat_proyek("full_load")
tulis_file(full, "z_hari_2.xlsx", file_hari_2)
hasil_full = jalankan(full, "full load (dua file sekaligus, satu run)")
print(pd.DataFrame([hasil_full]).to_string(index=False))

kolom = "transaction_id, amount, updated_at, transaction_status"
a = duckdb.connect(str(inc / "warehouse.duckdb"), read_only=True).execute(
    f"SELECT {kolom} FROM silver.transactions ORDER BY transaction_id").df()
b = duckdb.connect(str(full / "warehouse.duckdb"), read_only=True).execute(
    f"SELECT {kolom} FROM silver.transactions ORDER BY transaction_id").df()
print("\nIsi Silver incremental SAMA PERSIS dengan full load:", a.equals(b))
print("Transaksi dengan amount hasil update telat (1.000.000):", int((a["amount"] == 1000000).sum()))


# %% [Uji - Jawaban]
# Yang dibuktikan (hasil Uji 2 dan Uji 3):
#   1. Run pertama memuat semua data, semua langkah SUCCESS.
#   2. File hari 2 hanya memproses transaksi yang terdampak; update telat menang
#      karena updated_at-nya lebih baru (late-arriving data tertangani).
#   3. Retry tanpa file baru: Bronze dan Silver tidak berubah (idempoten).
#   4. File rusak: run berhenti di bronze (FAILED), alert CRITICAL tercatat,
#      Bronze dan Silver tidak berubah (tidak ada data setengah jadi).
#   5. Setelah file rusak disingkirkan, run kembali SUCCESS.
#   Silver hasil beberapa run incremental SAMA PERSIS dengan full load dari nol.
# Catatan: alert volume_drop di langkah 2 wajar, karena file uji hanya berisi 55 baris
# (median batch sebelumnya 12.300). Ini menunjukkan alert volume bekerja.