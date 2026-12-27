# Data

| Lokasi | Isi | Di repo |
|---|---|---|
| `sources/weather_events_2021_2022.csv` | **Sumber 1** yang dibaca pipeline: 291.911 baris × 14 kolom, 32 MB | Ya |
| `sources/synthetic_report.json` | Catatan pembuatan data sintetis (jumlah dan seed) | Ya |
| `WeatherEvents_full.csv` | Dataset awal 1.048.575 baris, 112 MB | Tidak, terlalu besar untuk GitHub |
| `warehouse_etl/` | Salinan CSV tiap tabel hasil transform, dibuat setiap run ETL | Tidak |

## Asal dan perubahan

- **Asal:** US Weather Events (2016–2022), Kaggle, oleh Sobhan Moosavi dkk.
- **Lisensi:** CC BY-NC-SA 4.0 (penggunaan nonkomersial, sebutkan sumber, bagikan dengan lisensi yang sama).
- **Dataset awal dibatasi 1.048.575 baris** dan tanggalnya berformat `M/D/YY H:MM`.
- **Difilter ke 2021–2022** menjadi 284.793 event, agar muat di Supabase free tier (500 MB).
- **Ditambah data sintetis** (seed 42): 5.695 duplikat persis, 1.423 duplikat kunci, 2.847 presipitasi dan 1.423
  severity dikosongkan, serta 2.847 nilai `Type` dengan format tidak konsisten. Metode, alasan, dan keterbatasannya
  dijelaskan di `../src/prepare_sources.py`.

`prepare_sources.py` tidak perlu dijalankan ulang. Skrip itu hanya cocok dengan `WeatherEvents_full.csv` yang dipakai
proyek ini; file yang diunduh langsung dari Kaggle memiliki jumlah baris dan format tanggal yang berbeda.
