# %% [BQ 1] Koneksi ke Google BigQuery
# Versi cloud dari pipeline.py: logika sama (Bronze, Silver, Gold, Quality, Monitor),
# tetapi data disimpan dan diolah di BigQuery.
#
# Sebelum menjalankan (lihat cloud_bigquery/SETUP_BIGQUERY.md):
#   1. Buat project di Google Cloud + aktifkan BigQuery sandbox (gratis, tanpa kartu kredit)
#   2. Install: pip install google-cloud-bigquery db-dtypes pyarrow pandas openpyxl
#   3. Login sekali: gcloud auth application-default login
#   4. Isi BQ_PROJECT di bawah (atau variabel lingkungan BQ_PROJECT)
import hashlib
import json
import os
import re
import urllib.request
from contextlib import contextmanager
from datetime import datetime, timedelta, timezone
from pathlib import Path

import pandas as pd
from google.cloud import bigquery

ROOT = Path.cwd()
if ROOT.name in ("scripts", "cloud_bigquery"):
    ROOT = ROOT.parent
SQL_DIR = ROOT / "cloud_bigquery" / "sql"

BQ_PROJECT = os.environ.get("BQ_PROJECT", "retail-data-platform-516905")
BQ_LOCATION = os.environ.get("BQ_LOCATION", "asia-southeast2")   # Jakarta
PREFIX = "retail_"                                                 # dataset: retail_bronze, dst.
LAPISAN = ["bronze", "silver", "gold", "quality", "ops"]

client = bigquery.Client(project=BQ_PROJECT, location=BQ_LOCATION)

for lapisan in LAPISAN:
    ds = bigquery.Dataset(f"{BQ_PROJECT}.{PREFIX}{lapisan}")
    ds.location = BQ_LOCATION
    client.create_dataset(ds, exists_ok=True)


def tabel(nama):
    """'bronze.transactions' -> 'project.retail_bronze.transactions'"""
    lapisan, t = nama.split(".")
    return f"{BQ_PROJECT}.{PREFIX}{lapisan}.{t}"


def sql_lengkap(teks):
    """Ubah 'silver.x' di SQL menjadi `project`.retail_silver.x (nama lengkap BigQuery)."""
    pola = r"(?<![\w'`.])(" + "|".join(LAPISAN) + r")\.(?=\w)"
    teks = re.sub(pola, lambda m: f"`{BQ_PROJECT}`.{PREFIX}{m.group(1)}.", teks)
    return teks


def jalankan_file(path):
    """Jalankan satu file SQL sebagai satu skrip BigQuery; kembalikan hasil pernyataan terakhir."""
    teks = sql_lengkap(Path(path).read_text())
    return client.query(teks).result()


def query(teks, params=None):
    cfg = bigquery.QueryJobConfig(query_parameters=params or [])
    return client.query(sql_lengkap(teks), job_config=cfg).result().to_dataframe(
        create_bqstorage_client=False)   # jalur REST: cukup izin Data Editor + Job User


def ada_tabel(nama):
    try:
        client.get_table(tabel(nama))
        return True
    except Exception:
        return False


def tambah_baris(nama, baris, schema):
    """Tambah baris lewat LOAD JOB (bukan INSERT): sandbox tidak mengizinkan DML/streaming."""
    cfg = bigquery.LoadJobConfig(schema=schema, write_disposition="WRITE_APPEND",
                                 source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON)
    if ada_tabel(nama):       # opsi ini hanya berlaku untuk tabel yang sudah ada
        cfg.schema_update_options = [bigquery.SchemaUpdateOption.ALLOW_FIELD_ADDITION]
    client.load_table_from_json(baris, tabel(nama), job_config=cfg).result()


S = bigquery.SchemaField
SKEMA_OPS = {
    "ops.file_registry": [S("file_hash", "STRING"), S("source_file", "STRING"), S("batch_id", "STRING"),
                          S("rows_loaded", "INT64"), S("loaded_at", "TIMESTAMP")],
    "ops.schema_changes": [S("batch_id", "STRING"), S("sheet", "STRING"), S("column_name", "STRING"),
                           S("change_type", "STRING"), S("detected_at", "TIMESTAMP")],
    "ops.run_log": [S("run_id", "STRING"), S("step", "STRING"), S("status", "STRING"),
                    S("started_at", "TIMESTAMP"), S("finished_at", "TIMESTAMP"),
                    S("duration_s", "FLOAT64"), S("message", "STRING")],
    "ops.alerts": [S("run_id", "STRING"), S("level", "STRING"), S("kind", "STRING"),
                   S("message", "STRING"), S("created_at", "TIMESTAMP")],
    "ops.silver_processed_batches": [S("batch_id", "STRING"), S("processed_at", "TIMESTAMP")],
}
for nama, skema in SKEMA_OPS.items():
    client.create_table(bigquery.Table(tabel(nama), schema=skema), exists_ok=True)

print("Terhubung ke BigQuery project:", BQ_PROJECT, "| lokasi:", BQ_LOCATION)

# %% [BQ 2] Log run dan alert (sama dengan pipeline.py)
RUN_ID = "R_" + datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S_%f")


def sekarang_iso():
    return datetime.now(timezone.utc).isoformat()


def kirim_alert(level, jenis, pesan):
    tambah_baris("ops.alerts", [{"run_id": RUN_ID, "level": level, "kind": jenis,
                                 "message": pesan[:1000], "created_at": sekarang_iso()}],
                 SKEMA_OPS["ops.alerts"])
    print(f"[ALERT {level}] {jenis}: {pesan}")
    url = os.environ.get("ALERT_WEBHOOK_URL")
    if url:
        try:
            req = urllib.request.Request(url, data=json.dumps({"text": f"[{level}] {jenis}: {pesan}"}).encode(),
                                         headers={"Content-Type": "application/json"})
            urllib.request.urlopen(req, timeout=10)
        except Exception as e:
            print("Gagal mengirim ke webhook:", e)


@contextmanager
def langkah(nama):
    mulai = datetime.now(timezone.utc)

    def catat(status, pesan):
        selesai = datetime.now(timezone.utc)
        tambah_baris("ops.run_log", [{"run_id": RUN_ID, "step": nama, "status": status,
                                      "started_at": mulai.isoformat(), "finished_at": selesai.isoformat(),
                                      "duration_s": (selesai - mulai).total_seconds(),
                                      "message": pesan[:500]}], SKEMA_OPS["ops.run_log"])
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
# %% [Bronze 1] Kontrak skema + muat file baru ke Bronze
SHEETS = ["transactions", "customers", "branches"]
KONTRAK = {
    "transactions": ["transaction_id", "customer_id", "branch_id", "transaction_date",
                     "amount", "currency", "transaction_status", "updated_at"],
    "customers":    ["customer_id"],
    "branches":     ["branch_id", "branch_status", "opening_date"],
}


class SkemaRusak(Exception):
    """Kolom wajib tidak ada di file sumber."""


def hitung_hash(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def muat_bronze(path):
    file_hash = hitung_hash(path)
    sudah = query("SELECT batch_id FROM ops.file_registry WHERE file_hash = @h",
                  [bigquery.ScalarQueryParameter("h", "STRING", file_hash)])
    if len(sudah):
        print(f"{Path(path).name} sudah pernah dimuat (batch {sudah.iloc[0, 0]}). Dilewati.")
        return None

    data = {s: pd.read_excel(path, sheet_name=s, dtype=str) for s in SHEETS}
    for sheet, df in data.items():                       # cek kontrak SEMUA sheet dulu
        hilang = [k for k in KONTRAK[sheet] if k not in df.columns]
        if hilang:
            raise SkemaRusak(f"File {Path(path).name}, sheet '{sheet}': kolom WAJIB hilang {hilang}. "
                             f"Tidak ada data yang dimuat.")

    batch_id = "B_" + datetime.now(timezone.utc).strftime("%Y%m%d_%H%M%S_%f")
    waktu_muat = datetime.now(timezone.utc)
    total = 0
    for sheet, df in data.items():
        df = df.astype(object).where(df.notna(), None)  # NaN -> None (JSON tidak kenal NaN)
        kolom_lama = ({f.name for f in client.get_table(tabel(f"bronze.{sheet}")).schema}
                      if ada_tabel(f"bronze.{sheet}") else None)
        df["_row_num"] = range(1, len(df) + 1)
        df["_source_file"] = f"{Path(path).name}#{sheet}"
        df["_batch_id"] = batch_id
        df["_ingested_at"] = waktu_muat.isoformat()
        skema = ([S(c, "STRING") for c in df.columns if not c.startswith("_")]
                 + [S("_row_num", "INT64"), S("_source_file", "STRING"),
                    S("_batch_id", "STRING"), S("_ingested_at", "TIMESTAMP")])
        # Load job (bukan INSERT). ALLOW_FIELD_ADDITION: kolom baru dari sumber diterima.
        tambah_baris(f"bronze.{sheet}", df.to_dict("records"), skema)

        if kolom_lama is not None:                       # kolom baru = additive change, dicatat
            baru = [c for c in df.columns if c not in kolom_lama]
            if baru:
                tambah_baris("ops.schema_changes",
                             [{"batch_id": batch_id, "sheet": sheet, "column_name": c,
                               "change_type": "ADDED", "detected_at": sekarang_iso()} for c in baru],
                             SKEMA_OPS["ops.schema_changes"])
                print(f"{sheet}: kolom baru diterima dan dicatat -> {baru}")
        print(f"{sheet:<13}: {len(df):>6} baris dimuat")
        total += len(df)

    tambah_baris("ops.file_registry", [{"file_hash": file_hash, "source_file": Path(path).name,
                                        "batch_id": batch_id, "rows_loaded": total,
                                        "loaded_at": waktu_muat.isoformat()}],
                 SKEMA_OPS["ops.file_registry"])
    print(f"Batch {batch_id} selesai, total {total} baris")
    return batch_id


FILE_MASUK = sorted(f for f in (ROOT / "raw").glob("*.xlsx") if not f.name.startswith("~$"))
BATCH_RUN_INI = []
with langkah("bronze"):
    for f in FILE_MASUK:
        b = muat_bronze(f)
        if b:
            BATCH_RUN_INI.append(b)
print("Batch baru di run ini:", BATCH_RUN_INI or "tidak ada")

# %% [Silver 1] Silver (incremental) di BigQuery
with langkah("silver"):
    for f in sorted((SQL_DIR / "silver").glob("*.sql")):
        hasil = jalankan_file(f)
        print("Selesai:", f.name)
    n_kunci = list(hasil)[0]["n_kunci"]
    # Batch ditandai sudah diproses SETELAH Silver sukses -> gagal di tengah aman di-retry
    belum = query("""SELECT DISTINCT _batch_id AS batch_id FROM bronze.transactions
                     WHERE _batch_id NOT IN (SELECT batch_id FROM ops.silver_processed_batches)""")
    if len(belum):
        tambah_baris("ops.silver_processed_batches",
                     [{"batch_id": b, "processed_at": sekarang_iso()} for b in belum["batch_id"]],
                     SKEMA_OPS["ops.silver_processed_batches"])
print("Transaksi yang diproses ulang di run ini:", n_kunci)

print(query("""
    SELECT (SELECT COUNT(*) FROM bronze.transactions)            AS bronze,
           (SELECT COUNT(*) FROM silver.transactions_superseded) AS superseded,
           (SELECT COUNT(*) FROM silver.transactions_rejected)   AS rejected,
           (SELECT COUNT(*) FROM silver.transactions)            AS silver
""").to_string(index=False))


# %% [Gold 1] Gold di BigQuery
with langkah("gold"):
    for f in sorted((SQL_DIR / "gold").glob("*.sql")):
        jalankan_file(f)
        print("Selesai:", f.name)
for t in ["gold.dim_customer", "gold.dim_branch", "gold.dim_date",
          "gold.fact_transactions", "gold.agg_daily_branch"]:
    print(f"{t:<24}: {query(f'SELECT COUNT(*) AS n FROM {t}').iloc[0, 0]:>6} baris")


# %% [Quality 1] Gerbang kualitas
with langkah("quality"):
    for f in sorted((SQL_DIR / "quality").glob("*.sql")):
        jalankan_file(f)
        print("Selesai:", f.name)
    cek = query("SELECT check_name, expected, actual, expected = actual AS lolos FROM quality.checks")
    print(cek.to_string(index=False))
    if not cek["lolos"].all():
        raise RuntimeError(f"Quality gate gagal: {cek.loc[~cek['lolos'], 'check_name'].tolist()}")
    print("\nSemua cek lolos. Gold boleh dipublikasikan.")
    keluar = ROOT / "output" / "bigquery"
    keluar.mkdir(parents=True, exist_ok=True)
    for t in ["gold.agg_daily_branch", "quality.dq_log", "quality.checks"]:
        query(f"SELECT * FROM {t}").to_csv(keluar / f"{t.replace('.', '__')}.csv", index=False)
        print("Diekspor:", f"output/bigquery/{t.replace('.', '__')}.csv")

# %% [Monitor 1] Kesegaran data, volume, perubahan skema
# Aturan diagnosis sama dengan pipeline.py (sel Monitor 1) dan scripts/05_insiden4.py.
SLA_JAM = 24
sinyal = query("""
    SELECT (SELECT MAX(updated_at) FROM gold.fact_transactions)                         AS gold,
           (SELECT MAX(SAFE_CAST(updated_at AS DATETIME)) FROM bronze.transactions)     AS bronze
""").iloc[0]
data_gold, data_bronze = pd.Timestamp(sinyal["gold"]), pd.Timestamp(sinyal["bronze"])
terdaftar = set(query("SELECT file_hash FROM ops.file_registry")["file_hash"])
file_belum_dimuat = [f.name for f in FILE_MASUK if hitung_hash(f) not in terdaftar]

# Dataset studi kasus statis (data terakhir Juni 2026): waktu acuan disimulasikan.
# Di produksi: WAKTU_ACUAN = pd.Timestamp.now()
WAKTU_ACUAN = data_gold + timedelta(hours=6)
umur_gold = (WAKTU_ACUAN - data_gold).total_seconds() / 3600
if umur_gold <= SLA_JAM:
    print(f"Freshness SEHAT: data Gold berumur {umur_gold:.0f} jam (SLA {SLA_JAM} jam)")
elif file_belum_dimuat:
    kirim_alert("CRITICAL", "freshness:pipeline_ingest", f"file tiba tapi belum dimuat: {file_belum_dimuat}")
elif data_bronze > data_gold:
    kirim_alert("CRITICAL", "freshness:pipeline_transform", "Bronze lebih baru dari Gold")
else:
    kirim_alert("WARNING", "freshness:source", f"data Gold berumur {umur_gold:.0f} jam")

# Volume: baris batch baru dibanding median batch sebelumnya (turun > 50% = curiga)
for b in BATCH_RUN_INI:
    v = query("""
        SELECT (SELECT COUNT(*) FROM bronze.transactions WHERE _batch_id = @b) AS n_baru,
               (SELECT APPROX_QUANTILES(n, 2)[OFFSET(1)] FROM
                  (SELECT COUNT(*) AS n FROM bronze.transactions WHERE _batch_id <> @b GROUP BY _batch_id)) AS median_lalu
    """, [bigquery.ScalarQueryParameter("b", "STRING", b)]).iloc[0]
    if pd.notna(v["median_lalu"]) and v["n_baru"] < 0.5 * v["median_lalu"]:
        kirim_alert("WARNING", "volume_drop", f"batch {b}: {v['n_baru']} baris, median sebelumnya {v['median_lalu']}")
    else:
        print(f"Volume batch {b}: {v['n_baru']} baris (median sebelumnya: {v['median_lalu']})")

# Perubahan skema yang diterima di run ini
if BATCH_RUN_INI:
    perubahan = query("SELECT sheet, column_name FROM ops.schema_changes WHERE batch_id IN UNNEST(@bs)",
                      [bigquery.ArrayQueryParameter("bs", "STRING", BATCH_RUN_INI)])
    for _, r in perubahan.iterrows():
        kirim_alert("INFO", "schema_added_column", f"{r['sheet']}.{r['column_name']} ditambahkan ke Bronze")


# %% [Monitor 2] Ringkasan run
print(query("""SELECT step, status, ROUND(duration_s, 2) AS detik, message FROM ops.run_log
               WHERE run_id = @r ORDER BY started_at""",
            [bigquery.ScalarQueryParameter("r", "STRING", RUN_ID)]).to_string(index=False))
alert_run = query("SELECT level, kind, message FROM ops.alerts WHERE run_id = @r",
                  [bigquery.ScalarQueryParameter("r", "STRING", RUN_ID)])
print("\nAlert di run ini:")
print(alert_run.to_string(index=False) if len(alert_run) else "tidak ada")

# %%
