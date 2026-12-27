"""
prepare_sources.py – menyiapkan SUMBER DATA 1 (CSV) untuk Tugas Besar UAS.

Dijalankan sekali sebelum pipeline; hasilnya dianggap sebagai "sistem sumber" yang dibaca ETL dan ELT.

1. Scoping dataset
   Kaggle "US Weather Events 2016–2022" (1.048.575 baris) dibatasi ke event yang dimulai tahun 2021–2022
   (284.793 baris) karena kapasitas Supabase free tier (500 MB) harus menampung data lake/raw, warehouse ETL,
   warehouse ELT, dan database aplikasi Metabase sekaligus. Jumlah ini tetap di atas syarat minimal 200.000 baris.

2. Synthetic data generation (untuk memenuhi syarat dataset mengandung duplikat & missing value yang beragam)
   a. Exact duplicates      : 2,0% baris disalin persis (simulasi data terkirim dua kali dari sistem sumber).
   b. Key duplicates        : 0,5% baris disalin dengan EventId sama tetapi teks berbeda format
                              (spasi tambahan / huruf kecil) — simulasi record ganda dari dua sistem input.
   c. Missing numerik       : 1,0% nilai Precipitation(in) dikosongkan.
   d. Missing kategorikal   : 0,5% nilai Severity dikosongkan.
   e. Inkonsistensi format  : 1,0% nilai Type ditulis huruf kecil / dengan spasi di tepi.
   Semua acak dengan seed 42 (dapat diulang). Ringkasan disimpan ke data/sources/synthetic_report.json.

   Potensi bias/keterbatasan: duplikat & missing dibuat acak seragam (MCAR), sedangkan di dunia nyata sering
   terkonsentrasi pada sumber/periode tertentu; nilai yang dikosongkan bukan "hilang" secara alami sehingga
   imputasi tidak bisa divalidasi terhadap penyebab sebenarnya. Pembatasan 2021–2022 menghilangkan tren
   jangka panjang 2016–2020.

Jalankan:  python src/prepare_sources.py   (butuh data/WeatherEvents_full.csv)
"""
from __future__ import annotations

import json
from pathlib import Path

import numpy as np
import pandas as pd

ROOT = Path(__file__).resolve().parents[1]
FULL_CSV = ROOT / "data" / "WeatherEvents_full.csv"
OUT_CSV = ROOT / "data" / "sources" / "weather_events_2021_2022.csv"
REPORT = ROOT / "data" / "sources" / "synthetic_report.json"
SEED = 42


def main():
    rng = np.random.default_rng(SEED)
    full = pd.read_csv(FULL_CSV, dtype=str, keep_default_na=False)          # dibaca apa adanya (teks)
    year = pd.to_datetime(full["StartTime(UTC)"], format="%m/%d/%y %H:%M", errors="coerce").dt.year
    base = full[year.isin([2021, 2022])].reset_index(drop=True)
    n = len(base)

    # c, d, e: ubah sebagian nilai pada salinan dasar
    df = base.copy()
    idx_precip = rng.choice(n, size=int(n * 0.010), replace=False)
    df.loc[idx_precip, "Precipitation(in)"] = ""
    idx_sev = rng.choice(n, size=int(n * 0.005), replace=False)
    df.loc[idx_sev, "Severity"] = ""
    idx_type = rng.choice(n, size=int(n * 0.010), replace=False)
    df.loc[idx_type, "Type"] = [f"  {t.lower()} " if i % 2 else t.lower() for i, t in enumerate(df.loc[idx_type, "Type"])]

    # a: exact duplicates
    exact = df.iloc[rng.choice(n, size=int(n * 0.020), replace=False)].copy()
    # b: key duplicates (EventId sama, format teks berbeda)
    key = df.iloc[rng.choice(n, size=int(n * 0.005), replace=False)].copy()
    key["City"] = key["City"].map(lambda s: f" {s.upper()} " if s else s)
    key["County"] = key["County"].str.lower()

    out = pd.concat([df, exact, key], ignore_index=True)
    out = out.sample(frac=1.0, random_state=SEED).reset_index(drop=True)   # acak urutan baris
    OUT_CSV.parent.mkdir(parents=True, exist_ok=True)
    out.to_csv(OUT_CSV, index=False)

    report = {
        "sumber_asli": "Kaggle US Weather Events 2016–2022 (WeatherEvents.csv)",
        "baris_sumber_asli": int(len(full)),
        "filter": "StartTime(UTC) tahun 2021–2022",
        "baris_setelah_filter": int(n),
        "seed": SEED,
        "exact_duplicates_ditambah": int(len(exact)),
        "key_duplicates_ditambah": int(len(key)),
        "precipitation_dikosongkan": int(len(idx_precip)),
        "severity_dikosongkan": int(len(idx_sev)),
        "type_format_diubah": int(len(idx_type)),
        "baris_file_sumber": int(len(out)),
        "kolom_file_sumber": int(out.shape[1]),
        "ukuran_file_mb": round(OUT_CSV.stat().st_size / 1e6, 2),
    }
    REPORT.write_text(json.dumps(report, indent=2, ensure_ascii=False), encoding="utf-8")
    print(json.dumps(report, indent=2, ensure_ascii=False))


if __name__ == "__main__":
    main()
