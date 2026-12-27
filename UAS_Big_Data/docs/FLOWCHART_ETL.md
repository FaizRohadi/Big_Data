# Flowchart ETL / ELT — Pipeline Cuaca UAS Big Data

![Flowchart ETL/ELT](flowchart_etl.png)

Versi gambar: [`flowchart_etl.png`](flowchart_etl.png) · sumber HTML (bisa diedit lalu di-screenshot ulang): [`flowchart_etl.html`](flowchart_etl.html)

---

## 1. Alur lengkap (Mermaid)

```mermaid
flowchart TB
  subgraph PREP["1 · Persiapan Sumber — prepare_sources.py (sekali)"]
    direction LR
    K["Kaggle US Weather Events<br/>2016–2022 · 1.048.575 baris"] --> F["Filter tahun 2021–2022<br/>→ 284.793 baris"]
    F --> S["Injeksi data sintetis (seed 42)<br/>2,0% exact duplicate · 0,5% key duplicate<br/>1,0% Precipitation kosong · 0,5% Severity kosong<br/>1,0% Type lowercase / berspasi"]
    S --> CSV[("weather_events_2021_2022.csv<br/>+ synthetic_report.json")]
  end

  API["NWS API<br/>api.weather.gov/alerts/active"]

  subgraph BATCH["Batch ETL — etl_pipeline.py"]
    direction TB
    E1["EXTRACT Sumber 1 — CSV<br/>baca dtype=str · raw copy ke data_lake"] --> C1["TRANSFORM Sumber 1 — clean_source1()<br/>snake_case · hapus duplikat · standardisasi<br/>missing value · flag imputasi"]
    C1 --> O1["OUTLIER & ENCODING<br/>durasi: IQR capping · presipitasi: Z-score log1p<br/>min–max normalization [0,1] · severity ordinal 0–4"]
    O1 --> FE
    E2["EXTRACT Sumber 2 — NWS API<br/>retry 4× · raw JSON ke data_lake<br/>json_normalize(features)"] --> C2["TRANSFORM Sumber 2 — transform_source2()<br/>alert_id unik · ISO8601 → UTC<br/>state_code dari UGC · duration · is_active"]
    C2 --> FE["ENRICH — enrich_features()<br/>start_time_local · start_hour_local · is_rush_hour<br/>precip_rate · events_same_location_month<br/>hours_since_prev_event · LEFT JOIN agregat NWS per state"]
    FE --> SC["BUILD STAR SCHEMA — build_star_schema()<br/>5 dimensi + 2 fakta + surrogate key"]
    SC --> VAL{"VALIDATE — 6 aturan<br/>lolos?"}
    VAL -- tidak --> ERR["PipelineError<br/>pipeline berhenti"]
    VAL -- ya --> LOAD["LOAD — 1 transaksi<br/>DDL dw_schema.sql → TRUNCATE → COPY FROM STDIN<br/>dims → facts → COMMIT → verifikasi COUNT(*)"]
    LOAD --> DW[("Supabase PostgreSQL<br/>schema dw")]
    DW --> AN["run_analytics()<br/>10 query → logs/query_results/q01…q10.csv"]
    AN --> MB["Metabase (Docker, db id 2)<br/>15 card dashboard"]
    MB --> PUB["Tailscale Funnel (HTTPS)<br/>link publik tanpa login"]
  end

  subgraph STREAM["Streaming 24/7 — nws_stream.py (Docker, tiap 300 detik)"]
    direction LR
    SE["EXTRACT — fetch()<br/>GET NWS alerts/active · retry 4×<br/>snapshot data_lake/raw/stream/<br/>(24 snapshot terakhir)"] --> ST["TRANSFORM<br/>transform_source2()<br/>(fungsi sama dengan batch)"]
    ST --> SL["LOAD — 1 transaksi<br/>pg_advisory_xact_lock<br/>ensure_dims() → UPSERT fact_nws_alert<br/>nonaktifkan alert expired / hilang dari feed<br/>update ringkasan dim_state<br/>log dw.etl_load_log step = 'stream'"]
    SL --> DW2[("dw.fact_nws_alert<br/>+ dw.dim_state")]
  end

  CSV --> E1
  API --> E2
  API --> SE
  DW2 -. "digabung lewat view dw.v_weather_events" .-> MB
```

---

## 2. Detail per tahap (batch)

| # | Tahap | Fungsi / file | Yang terjadi | Output |
|---|-------|---------------|--------------|--------|
| 1 | Persiapan sumber | `prepare_sources.py` | Dataset Kaggle 2016–2022 (1.048.575 baris) difilter ke 2021–2022 → 284.793 baris; injeksi data sintetis dengan seed 42 (2% exact duplicate, 0,5% key duplicate, 1% Precipitation kosong, 0,5% Severity kosong, 1% Type lowercase/berspasi) | `data/sources/weather_events_2021_2022.csv`, `synthetic_report.json` |
| 2 | Extract Sumber 1 | `extract_etl_source1()` | Baca CSV apa adanya (`dtype=str`, tanpa cleaning) lalu salin file mentah ke data lake | `data_lake/raw/etl/<run_id>/source1_weather_events.csv`, baris di `logs/extract_log.csv` |
| 3 | Extract Sumber 2 | `extract_etl_source2()` | GET NWS `alerts/active` (`status=actual`, `message_type=alert,update`) dengan retry 4× (backoff 2ⁿ detik) → simpan respons mentah JSON, lalu `pd.json_normalize(features)` | `data_lake/raw/etl/<run_id>/source2_nws_alerts.json`, baris di `extract_log.csv` |
| 4 | Transform Sumber 1 — cleaning | `clean_source1()` | Rename kolom → snake_case; hapus duplikat persis + duplikat `event_id` (simpan format terbersih via skor anomali); Type → Title Case, Severity `UNK` → `Unknown`, State → uppercase; parse waktu `%m/%d/%y %H:%M` → UTC; buang baris tanpa `event_id`/`type`/`start_time`; perbaiki `end < start`; missing value: Precipitation → median per Type, Severity → modus per Type, City → county → `"Unknown"`, ZIP → `"Unknown"` (+ flag `precip_imputed`, `severity_imputed`) | DataFrame bersih |
| 5 | Transform Sumber 1 — outlier & encoding | `handle_outliers()`, `normalize_encode()` | Durasi: IQR (`Q1−1.5·IQR` … `Q3+1.5·IQR`) → flag + capping; Presipitasi: Z-score > 3 pada `log1p` → flag + capping; min–max normalization [0,1] untuk `duration_norm`, `precipitation_norm`; ordinal encoding `severity_level` 0–4 | Kolom turunan + flag |
| 6 | Transform Sumber 2 | `transform_source2()` | Ambil `properties.*` (alert_id, event, severity, onset/ends/sent, urgency, certainty, areaDesc, UGC); `alert_id` unik; parse ISO8601 → UTC; `ends < onset` → NaT; default `"Unknown"`; `state_code` dari kode UGC; `duration_hours`; `is_active` (onset ≤ snapshot ≤ ends/∞) | DataFrame alert NWS |
| 7 | Enrichment + join | `enrich_features()` | `start_time_local` per zona waktu stasiun, `start_hour_local`, `is_rush_hour` (07–09, 16–19), `precip_rate_in_per_hour`, `events_same_location_month`, `hours_since_prev_event_location`; LEFT JOIN agregat NWS per state → `state_nws_active_alerts` | Fitur siap dimuat |
| 8 | Build star schema | `build_star_schema()` | 5 dimensi (`dim_date`, `dim_state`, `dim_location`, `dim_event_type`, `dim_severity`) + 2 fakta (`fact_weather_event`, `fact_nws_alert`); surrogate key + natural key (`event_id`, `alert_id`, `state_code`, `airport_code`) | 7 tabel (dict DataFrame) + salinan `data/warehouse_etl/*.csv` |
| 9 | Validasi | `validate()`, `validate_raw()` | 6 aturan: uniqueness, null, range, datatype, referential integrity, distribusi (proporsi tipe bergeser < 0,5 poin %, outlier < 15%); dibandingkan dengan validasi data mentah; gagal → `PipelineError` | `logs/transform_log.json` |
| 10 | Load | `load()` | Koneksi Supabase PostgreSQL (`sslmode=require`), jalankan DDL `sql/dw_schema.sql`; satu transaksi: `TRUNCATE` seluruh tabel `dw.*` (fact → dimensi) lalu `COPY FROM STDIN` urut `dim_date → dim_state → dim_location → dim_event_type → dim_severity → fact_weather_event → fact_nws_alert`; error → `ROLLBACK` total; verifikasi `COUNT(*)` tiap tabel vs hasil transform | Schema `dw` terisi; log di `dw.etl_load_log` + `logs/load_log.csv` |
| 11 | Query analitik | `run_analytics()` | 10 query di `sql/analytics_queries.sql` dijalankan berurutan; hasil dan waktu per query dicatat | `logs/query_results/q01…q10.csv` |
| 12 | Visualisasi publik | Metabase + Tailscale Funnel | Metabase (Docker) konek ke Supabase schema `dw` (db id 2) → 15 card di dashboard “Weather Monitor – ETL Pipeline (UAS Big Data)”; Tailscale Funnel mengekspos HTTPS tanpa login | `https://uas-weather.tail490cbb.ts.net/public/dashboard/7fe8f1dd-…ba#theme=night` |

---

## 3. Alur streaming (24/7)

`nws_stream.py` berjalan sebagai Docker service `nws_stream` (`restart: unless-stopped`), loop tiap `INTERVAL_SECONDS = 300` detik:

1. **Extract — `fetch()`**: GET NWS `alerts/active` (retry 4×, backoff 2ⁿ) → snapshot mentah `data_lake/raw/stream/nws_<UTC>.json` (disimpan 24 snapshot terakhir).
2. **Transform**: `transform_source2()` yang sama dengan batch (alert_id unik, ISO8601 → UTC, severity default `Unknown`, state dari UGC, duration_hours, is_active).
3. **Load — `ensure_dims()` + UPSERT** (satu transaksi + `pg_advisory_xact_lock('dw_nws_stream')`):
   - tambah nilai baru di `dim_date`, `dim_state`, `dim_event_type`, `dim_severity` bila belum ada;
   - `INSERT … ON CONFLICT (alert_id) DO UPDATE` ke `dw.fact_nws_alert` (alert baru di-insert, yang berubah di-update);
   - alert yang hilang dari feed / lewat `ends_utc` → `is_active = false`;
   - update `dw.dim_state` (`nws_total_alerts`, `nws_active_alerts`, `nws_severe_alerts`, `nws_snapshot_at`);
   - catat `dw.etl_load_log` dengan `step = 'stream'` (status SUCCESS/FAILED); satu siklus gagal tidak menghentikan worker.
4. **Konsumsi**: dashboard membaca `dw.fact_nws_alert`, `dw.dim_state`, dan view `dw.v_weather_events`:
   - `v_weather_events` = `fact_weather_event` (`source = 'historical'`) `UNION ALL` `fact_nws_alert` (`source = 'nws_streaming'`).

---

## 4. Skema warehouse (star / snowflake)

```mermaid
erDiagram
  dim_date ||--o{ fact_weather_event : date_key
  dim_date ||--o{ fact_nws_alert : date_key
  dim_state ||--o{ dim_location : state_key
  dim_state ||--o{ fact_nws_alert : state_key
  dim_location ||--o{ fact_weather_event : location_key
  dim_event_type ||--o{ fact_weather_event : event_type_key
  dim_event_type ||--o{ fact_nws_alert : event_type_key
  dim_severity ||--o{ fact_weather_event : severity_key
  dim_severity ||--o{ fact_nws_alert : severity_key
```

| Tabel | Tipe | Isi |
|-------|------|-----|
| `dw.dim_date` | dimensi | kalender (date_key yyyymmdd, tahun, kuartal, bulan, hari, `is_weekend`, `season`) |
| `dw.dim_state` | dimensi (induk `dim_location`) | `state_code`, region, `is_marine_zone`, ringkasan NWS (`nws_total_alerts`, `nws_active_alerts`, `nws_severe_alerts`, `nws_snapshot_at`) |
| `dw.dim_location` | dimensi (snowflake → `dim_state`) | `airport_code`, kota, county, zip, timezone, latitude, longitude, `state_key` |
| `dw.dim_event_type` | dimensi | `event_type`, `event_group` (Warning/Watch/Advisory/Statement/Other), `origin` (historical/nws) |
| `dw.dim_severity` | dimensi | `severity`, `severity_level` ordinal 0–4, `scale` (historical/CAP) |
| `dw.fact_weather_event` | fakta | 284.793 event historis: durasi, presipitasi, flag outlier/imputasi, fitur turunan, `state_nws_active_alerts` |
| `dw.fact_nws_alert` | fakta | alert NWS live (PK `alert_id`), `is_active`, `snapshot_at` |
| `dw.v_weather_events` | view | gabungan historis + live dengan kolom `source` |
| `dw.etl_load_log` | audit | semua load / verify / query / stream (step, objek, baris, status, waktu, pesan) |

Akses publik Supabase ke schema `dw` dicabut: `REVOKE ALL ON SCHEMA dw FROM anon, authenticated;` — dashboard mengakses lewat koneksi PostgreSQL Metabase.

---

## 5. Artefak & log

| Lokasi | Isi |
|--------|-----|
| `data/sources/` | `weather_events_2021_2022.csv`, `synthetic_report.json` |
| `data_lake/raw/etl/<run_id>/` | salinan mentah tiap ekstraksi batch (`source1_weather_events.csv`, `source2_nws_alerts.json`) |
| `data_lake/raw/stream/` | snapshot mentah NWS (`nws_<UTC>.json`, 24 terakhir) |
| `data/warehouse_etl/` | salinan CSV 7 tabel hasil transform |
| `logs/` | `extract_log.csv`, `transform_log.json`, `load_log.csv`, `etl_<run_id>.log`, `etl_summary_<run_id>.json`, `query_results/q01…q10.csv` |
| `dw.etl_load_log` | audit semua step load / verify / query / stream di warehouse |

## 6. Deployment (Docker Compose di server `192.168.1.21`)

| Service | Peran |
|---------|-------|
| `prepare` | jalankan `python src/prepare_sources.py` (sekali) |
| `etl` | jalankan `python src/etl_pipeline.py` (batch penuh) |
| `nws_stream` | streaming NWS tiap 300 detik, `restart: unless-stopped` |
| `metabase` | Metabase v0.65 di `127.0.0.1:3000` → Supabase PostgreSQL |
| `tailscale` (host network) | Tailscale Funnel HTTPS → `127.0.0.1:3000` → link publik tanpa login |
