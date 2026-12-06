# %% [Insiden 4a] Kumpulkan sinyal kesegaran (freshness) dari pipeline sendiri
# Keluhan: dashboard tidak diperbarui selama 2 hari.
# Pertanyaan kuncinya: datanya memang belum dikirim sumber (SOURCE DELAY),
# atau sudah dikirim tapi pipeline kita gagal memprosesnya (PIPELINE FAILURE)?
# Untuk membedakannya, kita butuh sinyal di SETIAP titik jalur data:
#   file tiba di folder raw -> file dimuat ke Bronze -> data sampai ke Gold
import hashlib
from datetime import datetime, timedelta
from pathlib import Path

import duckdb
import pandas as pd

ROOT = Path.cwd()
if ROOT.name == "scripts":
    ROOT = ROOT.parent
con = duckdb.connect(str(ROOT / "warehouse.duckdb"), read_only=True)


def kumpulkan_sinyal(con, folder_raw):
    """Empat sinyal, satu di setiap titik jalur data."""
    file_raw = sorted(folder_raw.glob("*.xlsx"))
    file_raw = [f for f in file_raw if not f.name.startswith("~$")]   # abaikan file kunci Excel
    terdaftar = {r[0] for r in con.execute("SELECT file_hash FROM ops.file_registry").fetchall()}
    belum_dimuat = [f.name for f in file_raw
                    if hashlib.sha256(f.read_bytes()).hexdigest() not in terdaftar]
    return {
        # 1) Kapan file terakhir TIBA dari sumber?
        "file_terakhir_tiba": max((datetime.fromtimestamp(f.stat().st_mtime) for f in file_raw),
                                  default=None),
        # 2) Ada file yang sudah tiba tapi BELUM dimuat?
        "file_belum_dimuat": belum_dimuat,
        # 3) Data terbaru di Bronze (isi dari sumber)
        "data_terbaru_bronze": con.execute(
            "SELECT MAX(TRY_CAST(updated_at AS TIMESTAMP)) FROM bronze.transactions").fetchone()[0],
        # 4) Data terbaru di Gold (yang dilihat dashboard)
        "data_terbaru_gold": con.execute(
            "SELECT MAX(updated_at) FROM gold.fact_transactions").fetchone()[0],
    }


sinyal_asli = kumpulkan_sinyal(con, ROOT / "raw")
for k, v in sinyal_asli.items():
    print(f"{k:<22}: {v}")


# %% [Insiden 4b] Aturan diagnosis: dari sinyal ke penyebab
SLA_JAM = 24          # dashboard dianggap basi kalau data Gold lebih tua dari ini
JADWAL_FILE_JAM = 24  # sumber dijanjikan mengirim file setiap 24 jam


def diagnosa(s, sekarang):
    """Urutan cek mengikuti jalur data dari hilir ke hulu."""
    umur_gold = (sekarang - s["data_terbaru_gold"]).total_seconds() / 3600
    if umur_gold <= SLA_JAM:
        return "SEHAT", f"data Gold berumur {umur_gold:.0f} jam (<= SLA {SLA_JAM} jam)"
    if s["file_belum_dimuat"]:
        return ("PIPELINE GAGAL (ingest)",
                f"file sudah tiba tapi belum masuk Bronze: {s['file_belum_dimuat']}")
    if s["data_terbaru_bronze"] > s["data_terbaru_gold"]:
        return ("PIPELINE GAGAL (transform)",
                "Bronze lebih baru dari Gold: Silver/Gold tidak berjalan atau gagal quality gate")
    umur_file = (sekarang - s["file_terakhir_tiba"]).total_seconds() / 3600
    if umur_file > JADWAL_FILE_JAM:
        return ("SOURCE DELAY",
                f"tidak ada file baru dari sumber selama {umur_file:.0f} jam "
                f"(jadwal setiap {JADWAL_FILE_JAM} jam)")
    return ("SOURCE: DATA TIDAK BERTAMBAH",
            "file tiba tepat waktu dan sudah dimuat, tapi isinya tidak lebih baru dari data lama")


# %% [Insiden 4c] Uji aturan dengan skenario
# Waktu "sekarang" disimulasikan relatif terhadap data, supaya skenario bisa diulang.
T0 = sinyal_asli["data_terbaru_gold"]       # anggap ini run terakhir yang sukses
skenario = {
    "1. normal (run tadi pagi sukses)": (
        dict(sinyal_asli, file_terakhir_tiba=T0, file_belum_dimuat=[]),
        T0 + timedelta(hours=6)),
    "2. sumber tidak mengirim file 2 hari": (
        dict(sinyal_asli, file_terakhir_tiba=T0, file_belum_dimuat=[]),
        T0 + timedelta(hours=48)),
    "3. file tiba, gagal dimuat ke Bronze": (
        dict(sinyal_asli, file_terakhir_tiba=T0 + timedelta(hours=24),
             file_belum_dimuat=["transactions_hari_ini.xlsx"]),
        T0 + timedelta(hours=48)),
    "4. Bronze terisi, Silver/Gold gagal": (
        dict(sinyal_asli, file_terakhir_tiba=T0 + timedelta(hours=24), file_belum_dimuat=[],
             data_terbaru_bronze=T0 + timedelta(hours=24)),
        T0 + timedelta(hours=48)),
    "5. file tiba, isinya data lama": (
        dict(sinyal_asli, file_terakhir_tiba=T0 + timedelta(hours=24), file_belum_dimuat=[]),
        T0 + timedelta(hours=48)),
}
hasil_4c = []
for nama, (s, sekarang) in skenario.items():
    status, alasan = diagnosa(s, sekarang)
    hasil_4c.append({"skenario": nama, "diagnosis": status, "alasan": alasan})
pd.set_option("display.max_colwidth", 120)
print(pd.DataFrame(hasil_4c).to_string(index=False))


# %% [Insiden 4c - Jawaban]
# Kelima skenario terdiagnosis berbeda, dan setiap diagnosis menunjuk TITIK jalur yang macet:
#   1 -> SEHAT
#   2 -> SOURCE DELAY                 : file tidak tiba        -> hubungi tim sumber
#   3 -> PIPELINE GAGAL (ingest)      : file tiba, tidak masuk -> cek log Bronze (mis. kontrak skema)
#   4 -> PIPELINE GAGAL (transform)   : Bronze baru, Gold lama -> cek SQL Silver/Gold, quality gate
#   5 -> SOURCE: DATA TIDAK BERTAMBAH : file tiba, isi lama    -> tanya sumber (ekstrak salah tanggal)
# Kunci pembeda: bandingkan sinyal ANTAR titik. "Gold basi" saja tidak cukup,
# karena gejalanya sama untuk semua skenario 2 sampai 5.


# %% [Insiden 4 - Jawaban PDF]
# 1) Bagaimana memonitor kesegaran data
#    Ukur umur data di setiap titik jalur, setiap kali pipeline jalan DAN secara terjadwal
#    terpisah (mis. tiap jam), supaya monitoring tetap jalan walau pipeline-nya mati:
#      - file terakhir tiba (waktu file di folder raw)
#      - file terakhir dimuat (ops.file_registry.loaded_at) + file yang tiba tapi belum dimuat
#      - data terbaru di Bronze (MAX updated_at)
#      - data terbaru di Gold (MAX updated_at fact) = yang dilihat dashboard
#    Tampilkan "data per tanggal ..." di dashboard, supaya pengguna tahu kalau data basi.
#
# 2) Metrik dan alert
#    | Metrik                         | Ambang (awal, disesuaikan)  | Penerima      |
#    | umur data Gold                 | > 24 jam -> warning,         | data engineer |
#    |                                | > 48 jam -> critical         | + pemilik dash|
#    | file sumber belum tiba         | > jadwal + 2 jam toleransi   | tim sumber    |
#    | file tiba tapi belum dimuat    | > 1 jam                      | data engineer |
#    | Bronze lebih baru dari Gold    | > 1 jam                      | data engineer |
#    | run gagal / quality gate gagal | langsung                     | data engineer |
#    | jumlah baris batch vs biasanya | turun > 50% dari median 7 hr | data engineer |
#    Ambang di atas adalah nilai awal yang konservatif, bukan hasil pengukuran.
#
# 3) Membedakan source delay vs pipeline failure
#    Ikuti jalur dari hilir ke hulu (Sel 4b):
#      file belum tiba                    -> SOURCE DELAY
#      file tiba, belum masuk Bronze      -> PIPELINE GAGAL (ingest)
#      Bronze lebih baru dari Gold        -> PIPELINE GAGAL (transform)
#      semua lancar tapi isi file lama    -> masalah di SUMBER (isi), bukan keterlambatan


# %% [Insiden 4 - Kesimpulan]
# Gejala   : dashboard tidak diperbarui 2 hari.
# Inti     : "data basi" adalah GEJALA yang sama untuk beberapa penyebab berbeda.
#            Satu metrik di ujung (umur Gold) hanya memberi tahu ADA masalah,
#            bukan DI MANA masalahnya.
# Desain   : sinyal di setiap titik jalur (file tiba, file dimuat, Bronze, Gold)
#            + aturan diagnosis berurutan + alert ke pihak yang tepat.
# Bukti    : Sel 4c, lima skenario menghasilkan lima diagnosis berbeda.
# Batasan  : skenario disimulasikan (waktu dan file dibuat-buat), belum diuji dengan
#            kejadian nyata. Waktu tiba diambil dari waktu modifikasi file, yang bisa
#            berubah kalau file disalin ulang; di produksi lebih baik dicatat saat file diterima.


# %% Tutup koneksi supaya warehouse.duckdb tidak terkunci untuk pipeline.py
con.close()