# BIG_DATA — UAS Big Data: ETL & Streaming Cuaca AS + Dashboard Metabase

Proyek Tugas Besar UAS mata kuliah **Big Data**: pipeline **ETL batch** + **ingestion streaming** data cuaca
Amerika Serikat, dimuat ke **data warehouse star schema** di Supabase PostgreSQL (schema `dw`), lalu
divisualisasikan pada **dashboard Metabase** bergaya dark navy & aksen emas.

## Dashboard publik (tanpa login)

- **URL:** <https://uas-weather.tail490cbb.ts.net/public/dashboard/7fe8f1dd-b56e-40ef-9134-5875396012ba#theme=night>
- 15 card: 4 KPI, tren bulanan historis vs live NWS, top event types, top states, distribusi severity,
  distribusi jam, hari kerja vs akhir pekan, musim × tipe cuaca, severity per region, bandara teraktif,
  alert NWS live per severity, ringkasan outlier & imputasi.
- Filter interaktif: Tahun, Tipe cuaca, State, Severity.
- Hosting: Docker di server (Metabase + worker streaming + Tailscale Funnel → HTTPS). Lihat [`server/`](server/README.md).

## Arsitektur

![Arsitektur sistem](UAS_Big_Data/docs/arsitektur_sistem.png)

Bagian ELT (garis putus-putus) dikerjakan anggota tim lain dan belum ada di repo ini.
Alur rinci:

```
Kaggle US Weather Events 2016–2022 ──► prepare_sources.py ──► sumber CSV 2021–2022 + data sintetis (seed 42)
                                                                       │
NWS API alerts/active ──────────────────────────────┐                  ▼
                                                    │      etl_pipeline.py (batch)
                                                    │  extract → data lake → transform pandas →
                                                    │  validasi 11 aturan → load 1 transaksi → 10 query analitik
                                                    │                  │
                                                    └──► nws_stream.py (streaming tiap 300 detik)
                                                           upsert dw.fact_nws_alert + update dim_state
                                                                       │
                                                                       ▼
                                                   Supabase PostgreSQL — schema dw (star schema)
                                                                       │
                                                                       ▼
                                                   Metabase (dashboard) → Tailscale Funnel (publik)
```

Hasil batch: **284.793** event cuaca historis (2021-01-01 s.d. 2022-12-31) pada `dw.fact_weather_event`.
Hasil streaming: alert NWS live yang terkumpul pada `dw.fact_nws_alert` (status aktif di kolom `is_active`,
diperbarui tiap 5 menit; ringkasan per state di `dw.dim_state`).
Lihat diagram lengkap di [`UAS_Big_Data/docs/FLOWCHART_ETL.md`](UAS_Big_Data/docs/FLOWCHART_ETL.md)
dan gambar [`flowchart_etl.png`](UAS_Big_Data/docs/flowchart_etl.png).

## Struktur folder

```
.
├── UAS_Big_Data/                  # proyek utama UAS (source of truth)
│   ├── src/
│   │   ├── prepare_sources.py     # scoping dataset 2021–2022 + injeksi duplikat/missing (seed 42)
│   │   ├── etl_pipeline.py        # pipeline ETL batch lengkap (extract → transform → validate → load → analytics)
│   │   └── nws_stream.py          # worker streaming NWS tiap 300 detik
│   ├── sql/
│   │   ├── dw_schema.sql          # DDL star schema, view dw.v_weather_events, etl_load_log
│   │   ├── analytics_queries.sql  # 10 query analitik dashboard
│   │   └── manual_test_input.sql
│   ├── data/sources/              # sumber 1 (CSV 32 MB) yang langsung dibaca pipeline
│   ├── docs/
│   │   ├── arsitektur_sistem.png  # sumber, data lake, ETL, ELT, warehouse, dashboard
│   │   ├── ERD.md, erd_dw.png     # ERD star schema dan alasan desain
│   │   ├── DATA_DICTIONARY.md     # arti setiap kolom di schema dw
│   │   ├── FLOWCHART_ETL.md       # flowchart Mermaid + detail tiap tahap
│   │   ├── flowchart_etl.png/.html
│   │   └── Perbandingan_ETL_vs_ELT.docx
│   ├── deploy/metabase-hf/        # image Metabase (dipakai container metabase di server)
│   ├── logs/                      # log ETL & output query (q01–q10)
│   ├── docker-compose.yml         # service prepare, etl, nws_stream
│   ├── Dockerfile, requirements.txt, .env.example
├── server/                        # konfigurasi hosting: container yang berjalan di server
│   ├── README.md                  # daftar container, cara memasang, dan cara mengecek
│   ├── docker-compose.yml         # salinan compose di /opt/uas-bigdata (metabase, nws_stream, etl, prepare)
│   ├── .env.example               # template kredensial server
│   └── tailscale/                 # container Tailscale + konfigurasi Funnel (link publik)
└── docker-compose.yml             # Metabase lokal (http://localhost:3000)
```

## Cara menjalankan

### 1. Unduh repo dan siapkan `.env`

Yang dibutuhkan: Docker dan satu project Supabase (free tier cukup).

```bash
git clone https://github.com/FaizRohadi/Big_Data.git
cd Big_Data
```


Salin `UAS_Big_Data/.env.example` menjadi `UAS_Big_Data/.env`, lalu isi kredensial Supabase
(host/port/database/user/password, `sslmode=require`) dan `NWS_USER_AGENT`.
File `.env` **tidak** di-commit.

### 2. Pipeline batch & streaming (folder `UAS_Big_Data`)

```bash
cd UAS_Big_Data

# Pipeline ETL lengkap: extract → transform → validate → load ke Supabase → analytics
docker compose run --rm etl

# Worker streaming NWS 24/7 (tiap 300 detik → dw.fact_nws_alert)
docker compose up -d nws_stream
```

Data sumber sudah disertakan di `UAS_Big_Data/data/sources/`, jadi tidak perlu mengunduh dari Kaggle dan tidak
perlu menjalankan service `prepare`. Asal, lisensi, dan perubahan datanya ada di
[`UAS_Big_Data/data/README.md`](UAS_Big_Data/data/README.md).

Pipeline ETL membuat schema `dw` sendiri. Setiap run mengosongkan lalu mengisi ulang schema itu, termasuk riwayat
alert NWS.

### 3. Metabase lokal (opsional, dari root repo)

```bash
docker compose up -d metabase
# buka http://localhost:3000
```

## File yang sengaja tidak di-commit

Daftar lengkap ada di [`.gitignore`](.gitignore):

| Yang dikecualikan | Alasan |
|---|---|
| Semua `.env` | berisi password/kredensial Supabase & Metabase |
| `UAS_Big_Data/data_lake/`, `data/warehouse_etl/`, `WeatherEvents_full.csv` | besar dan dapat dihasilkan ulang; sumber yang dipakai pipeline tetap disertakan |
| `Backup/`, `.mcp.json` | arsip tugas mingguan dan konfigurasi tool lokal, bukan bagian proyek UAS |
| `UAS_Big_Data/BIG_DATA/` | repo git kosong (clone bersarang), bukan bagian proyek |
| `big data` | file sesi tool lokal, bukan bagian proyek |
| `__pycache__/`, `.claude/`, dll. | artefak lokal |

Kredensial admin Metabase dan catatan server hanya disimpan di server (`/opt/uas-bigdata/`), tidak di repo ini.
