# %% [Sel 1] Import library dan baca data
import pandas as pd
from pathlib import Path


ROOT = Path.cwd()
if ROOT.name == "scripts":
    ROOT = ROOT.parent

FILE = ROOT / "raw" / "study_case.xlsx"
print("Membaca file:", FILE)

transactions = pd.read_excel(FILE, sheet_name="transactions", dtype=str)
customers = pd.read_excel(FILE, sheet_name="customers", dtype=str)
branches = pd.read_excel(FILE, sheet_name="branches", dtype=str)

print("Data berhasil dibaca")
# %% [Sel 2] Kenali bentuk data
for nama, df in [("transactions", transactions), ("customers", customers), ("branches", branches)]:
    print(f"\n=== {nama}: {df.shape[0]} baris, {df.shape[1]} kolom ===")
    print(list(df.columns))

print("\nContoh 5 baris pertama transactions:")
print(transactions.head())
# %% [Sel 3] Nilai kosong per kolom
for nama, df in [("transactions", transactions), ("customers", customers), ("branches", branches)]:
    kosong = df.isna().sum()
    kosong = kosong[kosong > 0]
    print(f"\n=== {nama} ===")
    print(kosong if len(kosong) else "Tidak ada nilai kosong")

# %% [Sel 4a] Duplikat di kunci utama
print("transaction_id dobel:", transactions["transaction_id"].duplicated().sum())
print("customer_id dobel   :", customers["customer_id"].duplicated().sum())
print("branch_id dobel     :", branches["branch_id"].duplicated().sum())

contoh = transactions[transactions["transaction_id"].duplicated(keep=False)]
print("\nContoh transaksi dobel:")
print(contoh.sort_values("transaction_id").head(6)[["transaction_id", "amount", "updated_at"]])

# %% [Sel 4b] Transaksi dobel: kolom apa saja yang berbeda antar versinya?
trx_dobel = transactions[transactions["transaction_id"].duplicated(keep=False)]
print("Jumlah baris transaksi dobel :", len(trx_dobel))
print("Jumlah transaction_id dobel  :", trx_dobel["transaction_id"].nunique())

# Untuk setiap transaction_id, hitung berapa nilai berbeda di setiap kolom.
# Hasil > 1 artinya kolom itu berbeda antar versinya.
berbeda = trx_dobel.groupby("transaction_id").nunique(dropna=False) > 1
print("\nBerapa transaction_id yang berbeda di setiap kolom:")
print(berbeda.sum().sort_values(ascending=False).to_string())

# %% [Sel 4c] Bisakah updated_at dipakai untuk memilih versi?

# 1. Pasangan yang updated_at-nya sama: apa yang membedakan kedua versinya?
sama_updated = trx_dobel.groupby("transaction_id")["updated_at"].nunique() == 1
id_sama = sama_updated[sama_updated].index
print("Pasangan dengan updated_at sama:", len(id_sama))

if len(id_sama) > 0:
    contoh = trx_dobel[trx_dobel["transaction_id"].isin(id_sama)].sort_values("transaction_id")
    print(contoh.head(6).to_string())

# 2. Apakah ada baris yang identik di SEMUA kolom?
print("\nBaris yang identik di semua kolom:", transactions.duplicated().sum())

# 3. Di posisi mana versi terbaru berada: baris atas atau baris bawah?

id_beda = sama_updated[~sama_updated].index
pasangan = trx_dobel[trx_dobel["transaction_id"].isin(id_beda)].copy()
pasangan["posisi_baris"] = pasangan.index

ringkas = pasangan.groupby("transaction_id").agg(
    baris_atas=("posisi_baris", "min"),
    baris_bawah=("posisi_baris", "max"),
)
baris_terbaru = (
    pasangan.sort_values("updated_at")
    .groupby("transaction_id")
    .tail(1)
    .set_index("transaction_id")["posisi_baris"]
)
ringkas["baris_terbaru"] = baris_terbaru

print("\nPasangan yang diperiksa:", len(ringkas))
print("Versi terbaru di baris yang lebih atas :", (ringkas["baris_terbaru"] == ringkas["baris_atas"]).sum())
print("Versi terbaru di baris yang lebih bawah:", (ringkas["baris_terbaru"] == ringkas["baris_bawah"]).sum())

# %% [Sel 4d] Customer dobel: kolom apa yang berbeda, dan bisakah ditentukan versi yang benar?

# 1. Ukuran masalah
cust_dobel = customers[customers["customer_id"].duplicated(keep=False)]
print("Jumlah baris customer dobel  :", len(cust_dobel))
print("Jumlah customer_id yang dobel:", cust_dobel["customer_id"].nunique())
print("Muncul berapa kali per customer_id:")
print(cust_dobel["customer_id"].value_counts().value_counts().rename_axis("muncul").to_string())

# 2. Kolom apa yang berbeda antar versinya?
berbeda = cust_dobel.groupby("customer_id").nunique(dropna=False) > 1
print("\nBerapa customer_id yang berbeda di setiap kolom:")
print(berbeda.sum().sort_values(ascending=False).to_string())

# 3. Satu contoh lengkap, diputar supaya kedua versi berdampingan
contoh_id = cust_dobel["customer_id"].iloc[0]
print(f"\nContoh: {contoh_id}")
print(customers[customers["customer_id"] == contoh_id].T.to_string())

# 4. Di posisi mana versi kedua berada?
posisi = cust_dobel.assign(posisi_baris=cust_dobel.index).groupby("customer_id")["posisi_baris"].agg(["min", "max"])
print("\nPosisi baris versi pertama: dari", posisi["min"].min(), "sampai", posisi["min"].max())
print("Posisi baris versi kedua  : dari", posisi["max"].min(), "sampai", posisi["max"].max())
print("Total baris tabel customers:", len(customers))

# %% [Sel 4e] Dampak duplikat: apa yang terjadi pada laporan kalau tidak dibereskan?
nilai = pd.to_numeric(transactions["amount"], errors="coerce")

# 1. Dampak transaksi dobel pada total uang
total_semua_baris = nilai.sum()
satu_versi = transactions.assign(nilai=nilai).drop_duplicates("transaction_id")
total_satu_versi = satu_versi["nilai"].sum()

print("=== Transaksi dobel ===")
print(f"Jumlah baris                    : {len(transactions):,}")
print(f"Jumlah transaksi unik           : {transactions['transaction_id'].nunique():,}")
print(f"Total amount, semua baris       : {total_semua_baris:,.0f}")
print(f"Total amount, satu versi per ID : {total_satu_versi:,.0f}")
print(f"Selisih                         : {total_semua_baris - total_satu_versi:,.0f}")

# 2. Dampak customer dobel saat transaksi digabung dengan tabel customers
gabung = transactions.merge(customers, on="customer_id", how="left")
print("\n=== Customer dobel saat join ===")
print(f"Baris transaksi sebelum join : {len(transactions):,}")
print(f"Baris setelah join           : {len(gabung):,}")
print(f"Bertambah                    : {len(gabung) - len(transactions):,}")

milik_cust_dobel = transactions["customer_id"].isin(
    customers.loc[customers["customer_id"].duplicated(), "customer_id"])
print(f"Transaksi milik customer dobel: {milik_cust_dobel.sum():,}")

nilai_gabung = pd.to_numeric(gabung["amount"], errors="coerce")
print(f"Total amount sebelum join    : {nilai.sum():,.0f}")
print(f"Total amount setelah join    : {nilai_gabung.sum():,.0f}")

# %% [Sel 5a] Cek nilai amount
amount = pd.to_numeric(transactions["amount"], errors="coerce")

print("amount kosong  :", amount.isna().sum())
print("amount negatif :", (amount < 0).sum())
print("amount nol     :", (amount == 0).sum())
print("amount terkecil:", amount.min())
print("amount terbesar:", amount.max())

# %% [Sel 5b] Seperti apa transaksi yang amount-nya bermasalah?

# Beri label jenis masalah amount untuk setiap transaksi
masalah_amount = pd.Series("Normal", index=transactions.index, name="masalah amount")
masalah_amount[amount.isna()] = "Kosong"
masalah_amount[amount < 0] = "Negatif"

# 1. Status transaksi per jenis masalah
print("1. Status transaksi per jenis masalah amount:")
print(pd.crosstab(masalah_amount, transactions["transaction_status"],
                  margins=True, margins_name="Total").to_string())

# 2. Seperti apa nilai yang negatif?
print("\n2. Seperti apa nilai amount yang negatif?")
print(amount[amount < 0].describe().round(0).to_string())

# 3. Apakah amount bermasalah ada di transaksi dobel?
#    Tandai setiap baris: transaksi tunggal, versi terbaru, atau versi lama.
urut = transactions.assign(urutan=transactions.index).sort_values(["updated_at", "urutan"])
versi_terbaru = ~urut.duplicated("transaction_id", keep="last")
versi = pd.Series("Satu-satunya", index=transactions.index, name="versi")
versi[transactions["transaction_id"].duplicated(keep=False)] = "Dobel, versi terbaru"
versi[versi_terbaru[~versi_terbaru].index] = "Dobel, versi lama"

print("\n3. Masalah amount menurut jenis versi transaksi:")
print(pd.crosstab(masalah_amount, versi, margins=True, margins_name="Total").to_string())

# %% [Sel 5c] Dampak amount bermasalah pada total uang
print("Jumlah transaksi       :", len(amount))
print("Yang ikut dijumlahkan  :", amount.notna().sum())
print(f"Total semua (sum)      : {amount.sum():,.0f}")
print(f"Total amount negatif   : {amount[amount < 0].sum():,.0f}")
print(f"Total tanpa negatif    : {amount[amount > 0].sum():,.0f}")

# %% [Sel 6a] Apakah setiap kode di transaksi terdaftar di tabel master?

def cek_foreign_key(df_anak, kolom, df_induk, kolom_induk):
    """Cari kode di df_anak[kolom] yang tidak ada di df_induk[kolom_induk]."""
    terdaftar = set(df_induk[kolom_induk])
    tidak_ditemukan = ~df_anak[kolom].isin(terdaftar)

    print(f"\n--- {kolom} ---")
    print("Jumlah baris yang kodenya tidak ditemukan:", tidak_ditemukan.sum())

    if tidak_ditemukan.sum() > 0:
        print("Kode apa saja yang tidak ditemukan, dan berapa kali muncul:")
        print(df_anak.loc[tidak_ditemukan, kolom].value_counts(dropna=False).to_string())

    return tidak_ditemukan

cust_tidak_ditemukan = cek_foreign_key(transactions, "customer_id", customers, "customer_id")
branch_tidak_ditemukan = cek_foreign_key(transactions, "branch_id", branches, "branch_id")

# %% [Sel 6b] Apakah kedua masalah terjadi di transaksi yang sama?

# Beri label kondisi untuk setiap transaksi
kondisi = pd.Series("Normal (kedua kode terdaftar)", index=transactions.index)
kondisi[cust_tidak_ditemukan & ~branch_tidak_ditemukan] = "Hanya customer_id tidak ditemukan"
kondisi[~cust_tidak_ditemukan & branch_tidak_ditemukan] = "Hanya branch_id tidak ditemukan"
kondisi[cust_tidak_ditemukan & branch_tidak_ditemukan] = "Keduanya tidak ditemukan"

# Hitung jumlah dan persentase per kondisi
ringkasan = kondisi.value_counts().rename_axis("Kondisi").reset_index(name="Jumlah")
ringkasan["Persen"] = (ringkasan["Jumlah"] / len(transactions) * 100).round(2)
print(ringkasan.to_string(index=False))

print("\nTotal transaksi dengan minimal satu kode tidak ditemukan:",
      (cust_tidak_ditemukan | branch_tidak_ditemukan).sum())

# %% [Sel 6c] Lihat contoh transaksi yang bermasalah
bermasalah = transactions[cust_tidak_ditemukan | branch_tidak_ditemukan]
print("Jumlah:", len(bermasalah))
print(bermasalah[["transaction_id", "customer_id", "branch_id", "transaction_date",
                  "amount", "transaction_status"]].sample(10, random_state=1).to_string())

# %% [Sel 6d] Lihat contoh per kondisi
kolom_tampil = ["transaction_id", "customer_id", "branch_id", "amount", "transaction_status"]

for label in ["Hanya customer_id tidak ditemukan",
              "Hanya branch_id tidak ditemukan",
              "Keduanya tidak ditemukan"]:
    print(f"\n=== {label} ===")
    print(transactions.loc[kondisi == label, kolom_tampil].head(3).to_string())

# %% [Sel 6e] Apakah kode-kode ini ada di tabel master?
print("Cari C03079 di tabel customers:")
print(customers[customers["customer_id"] == "C03079"][["customer_id", "customer_name", "city"]].to_string())

print("\nCari C99999 di tabel customers:")
print(customers[customers["customer_id"] == "C99999"][["customer_id", "customer_name", "city"]].to_string())

print("\nCari B019 di tabel branches:")
print(branches[branches["branch_id"] == "B019"][["branch_id", "branch_name", "city"]].to_string())

print("\nCari B999 di tabel branches:")
print(branches[branches["branch_id"] == "B999"][["branch_id", "branch_name", "city"]].to_string())

# %% [Sel 6f] Dampak kode tidak terdaftar: berapa yang hilang kalau memakai INNER JOIN?

# Pakai tabel master yang kodenya sudah unik, supaya efek customer dobel (Sel 4e)
# tidak tercampur. Di sini kita hanya ingin melihat efek kode yang tidak terdaftar.
cust_unik = customers.drop_duplicates("customer_id")[["customer_id", "city"]]
branch_unik = branches[["branch_id", "branch_name"]]
trx = transactions.assign(nilai=amount)

hasil = []
for cara in ["inner", "left"]:
    gabung = (trx.merge(cust_unik, on="customer_id", how=cara)
                 .merge(branch_unik, on="branch_id", how=cara))
    hasil.append({
        "Cara join": cara.upper(),
        "Jumlah baris": len(gabung),
        "Total amount": gabung["nilai"].sum(),
        "Transaksi SUCCESS": (gabung["transaction_status"] == "SUCCESS").sum(),
    })

tabel = pd.DataFrame(hasil).set_index("Cara join")
tabel.loc["Selisih (LEFT - INNER)"] = tabel.loc["LEFT"] - tabel.loc["INNER"]
tabel = tabel.astype({"Jumlah baris": int, "Transaksi SUCCESS": int})
print(tabel.to_string(formatters={"Total amount": "{:,.0f}".format}))

# %% [Sel 7a] Kenali isi tabel cabang
print(branches.to_string(index=False))

for kolom in ["branch_status", "branch_type", "region"]:
    print(f"\n{kolom}:")
    print(branches[kolom].value_counts(dropna=False).to_string())

# %% [Sel 7b] Transaksi menurut status cabang
info_cabang = branches[["branch_id", "branch_status", "opening_date"]]
trx_cabang = transactions.assign(nilai=amount).merge(info_cabang, on="branch_id", how="left")
trx_cabang["branch_status"] = trx_cabang["branch_status"].fillna("TIDAK TERDAFTAR")

ringkas = trx_cabang.groupby("branch_status").agg(
    jumlah_transaksi=("transaction_id", "count"),
    total_amount=("nilai", "sum"),
    transaksi_terakhir=("transaction_date", "max"),
)
ringkas["persen_transaksi"] = (ringkas["jumlah_transaksi"] / len(trx_cabang) * 100).round(1)
print(ringkas.to_string(formatters={"total_amount": "{:,.0f}".format}))

# %% [Sel 7c] Apakah ada transaksi sebelum cabangnya dibuka?
trx_cabang["tgl_trx"] = pd.to_datetime(trx_cabang["transaction_date"])
trx_cabang["tgl_buka"] = pd.to_datetime(trx_cabang["opening_date"])
sebelum_buka = trx_cabang["tgl_trx"] < trx_cabang["tgl_buka"]

print("Transaksi yang tanggalnya sebelum cabang dibuka:", sebelum_buka.sum())
print(trx_cabang.loc[sebelum_buka, ["transaction_id", "branch_id", "transaction_date", "opening_date"]].head(5).to_string())
print("\nPer cabang:")
print(trx_cabang[sebelum_buka].groupby("branch_id").size().sort_values(ascending=False).head(10).to_string())

# %% [Sel 7d] Kota di nama cabang vs kolom city
nama_kota = branches["branch_name"].str.replace(r"\s*Branch.*$", "", regex=True)
print(branches.assign(kota_di_nama=nama_kota)[["branch_id", "branch_name", "kota_di_nama", "city", "region"]].to_string(index=False))

# %% [Sel 8a] Rentang dan sebaran waktu
tgl_trx = pd.to_datetime(transactions["transaction_date"], errors="coerce")
tgl_upd = pd.to_datetime(transactions["updated_at"], errors="coerce")

print("Tanggal transaksi gagal dibaca:", tgl_trx.isna().sum())
print("updated_at gagal dibaca       :", tgl_upd.isna().sum())
print("Rentang tanggal transaksi     :", tgl_trx.min(), "s/d", tgl_trx.max())
print("Rentang updated_at            :", tgl_upd.min(), "s/d", tgl_upd.max())
print("\nTransaksi per bulan:")
print(tgl_trx.dt.to_period("M").value_counts().sort_index().to_string())
# %% [Sel 8b] Jarak antara transaksi terjadi dan terakhir diubah
selisih_jam = (tgl_upd - tgl_trx).dt.total_seconds() / 3600

print("updated_at lebih awal dari transaction_date:", (selisih_jam < 0).sum())
print("\nSebaran selisih (jam):")
print(selisih_jam.describe(percentiles=[0.5, 0.9, 0.99]).round(1).to_string())
print("\nBerapa transaksi yang masih berubah setelah ... jam:")
for batas in [24, 48, 72]:
    print(f"  lebih dari {batas} jam: {(selisih_jam > batas).sum()}")

# %% [Sel 9] Eksplorasi bebas: nilai unik, mata uang, dan format
for nama, df in [("transactions", transactions), ("customers", customers)]:
    print(f"\n=== {nama} ===")
    for kolom in df.columns:
        n = df[kolom].nunique()
        if n <= 12:
            print(f"{kolom} ({n} nilai): {df[kolom].value_counts(dropna=False).to_dict()}")

print("\nRingkasan amount per currency:")
print(transactions.assign(nilai=amount).groupby("currency")["nilai"].describe().round(0).to_string())

print("\nContoh format phone_number:")
print(customers["phone_number"].sample(10, random_state=3).to_string())

# %%
