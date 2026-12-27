# Data Dictionary (schema `dw`)

Kolom bertanda **ya** pada "Null" boleh kosong. Jumlah baris diambil dari Supabase pada 27 Desember 2026; tabel yang
diisi streaming terus bertambah.

## `fact_weather_event` (284.793 baris)
Satu baris = satu event cuaca historis di satu stasiun bandara.

| Kolom | Tipe | Null | Keterangan |
|---|---|---|---|
| `event_id` | text, **PK** | | ID event dari sumber, misalnya `W-1052787` |
| `date_key` | integer, FK | | Tanggal lokal mulainya event (`yyyymmdd`) |
| `location_key` | integer, FK | | Stasiun bandara |
| `event_type_key` | smallint, FK | | Tipe cuaca |
| `severity_key` | smallint, FK | | Tingkat keparahan |
| `start_time_utc` | timestamptz | | Waktu mulai (UTC) |
| `end_time_utc` | timestamptz | | Waktu selesai (UTC) |
| `start_time_local` | timestamp | | Waktu mulai menurut zona waktu stasiun |
| `start_hour_local` | smallint | | Jam mulai lokal, 0–23 |
| `is_rush_hour` | boolean | | Benar bila hari kerja dan jam 7–9 atau 16–19 |
| `duration_hours` | real | | Durasi asli dalam jam |
| `duration_hours_capped` | real | | Durasi setelah outlier dibatasi 2,708 jam |
| `duration_norm` | real | | Min-max 0–1 dari `duration_hours_capped` |
| `is_duration_outlier` | boolean | | Outlier durasi menurut metode IQR |
| `precipitation_in` | real | | Presipitasi (inci), sudah diimputasi |
| `precipitation_capped` | real | | Presipitasi setelah outlier dibatasi 0,683 inci |
| `precipitation_norm` | real | | Min-max 0–1 dari `precipitation_capped` |
| `is_precip_outlier` | boolean | | Outlier presipitasi: Z-score > 3 pada `log1p` |
| `precip_rate_in_per_hour` | real | | `precipitation_capped` dibagi `duration_hours_capped` (minimal 1 menit) |
| `precip_imputed` | boolean | | Presipitasi diisi median per tipe cuaca |
| `severity_imputed` | boolean | | Severity diisi modus per tipe cuaca |
| `events_same_location_month` | integer | | Jumlah event di stasiun dan bulan yang sama |
| `hours_since_prev_event_location` | real | ya | Jam sejak event sebelumnya mulai di stasiun itu; kosong untuk event pertama |
| `state_nws_active_alerts` | integer | | Jumlah alert NWS aktif di negara bagian itu **saat ETL dijalankan** (hasil join dengan sumber 2) |

## `fact_nws_alert` (10.318 baris, bertambah tiap 5 menit)
Satu baris = satu peringatan cuaca dari NWS.

| Kolom | Tipe | Null | Keterangan |
|---|---|---|---|
| `alert_id` | text, **PK** | | ID alert dari NWS (`urn:oid:…`) |
| `date_key` | integer, FK | | Tanggal mulai alert (UTC, `yyyymmdd`) |
| `state_key` | smallint, FK | | Negara bagian atau zona laut |
| `event_type_key` | smallint, FK | | Jenis peringatan |
| `severity_key` | smallint, FK | | Tingkat keparahan |
| `onset_utc` | timestamptz | | Mulai berlaku; memakai `effective` atau `sent` bila `onset` kosong |
| `ends_utc` | timestamptz | ya | Berakhir; memakai `expires` bila `ends` kosong |
| `sent_utc` | timestamptz | ya | Waktu alert dikirim NWS |
| `duration_hours` | real | ya | Selisih `ends_utc` dan `onset_utc` |
| `urgency` | text | | Urgensi menurut NWS, misalnya `Expected` |
| `certainty` | text | | Kepastian menurut NWS, misalnya `Likely` |
| `area_desc` | text | | Deskripsi area, maksimal 200 karakter |
| `is_active` | boolean | | Sedang berlaku pada pengambilan terakhir |
| `snapshot_at` | timestamptz | | Waktu data terakhir diambil dari API |

## `dim_date` (2.191 baris)

| Kolom | Tipe | Keterangan |
|---|---|---|
| `date_key` | integer, **PK** | `yyyymmdd` |
| `full_date` | date, unik | Tanggal |
| `year`, `quarter`, `month`, `day` | smallint | Komponen tanggal |
| `month_name`, `day_name` | text | Nama bulan dan hari (bahasa Inggris) |
| `day_of_week` | smallint | 1 = Senin sampai 7 = Minggu |
| `is_weekend` | boolean | Sabtu atau Minggu |
| `season` | text | Winter, Spring, Summer, atau Fall (belahan bumi utara) |

## `dim_location` (249 baris)

| Kolom | Tipe | Keterangan |
|---|---|---|
| `location_key` | integer, **PK** | Surrogate key |
| `airport_code` | text, unik | Kode stasiun bandara, misalnya `KJFK` |
| `city`, `county`, `zip_code` | text | Lokasi; `Unknown` bila tidak diketahui |
| `time_zone` | text | Zona waktu, misalnya `US/Eastern` |
| `latitude`, `longitude` | double precision | Koordinat stasiun |
| `state_key` | smallint, FK | Negara bagian |

## `dim_state` (70 baris)

| Kolom | Tipe | Null | Keterangan |
|---|---|---|---|
| `state_key` | smallint, **PK** | | Surrogate key |
| `state_code` | text, unik | | Kode 2 huruf negara bagian, atau zona laut NWS seperti `GM` |
| `region` | text | | Northeast, Midwest, South, West, atau Marine |
| `is_marine_zone` | boolean | | Benar untuk kode di luar 50 negara bagian dan DC |
| `nws_total_alerts` | integer | | Jumlah alert NWS yang tersimpan |
| `nws_active_alerts` | integer | | Jumlah alert yang sedang aktif |
| `nws_severe_alerts` | integer | | Alert aktif dengan `severity_level` 3 atau lebih |
| `nws_snapshot_at` | timestamptz | ya | Waktu ringkasan terakhir diperbarui |

Kode wilayah seperti Puerto Riko juga masuk kelompok `Marine`, karena bukan bagian dari empat region Census.

## `dim_event_type` (59 baris)

| Kolom | Tipe | Keterangan |
|---|---|---|
| `event_type_key` | smallint, **PK** | Surrogate key, sekaligus label encoding |
| `event_type` | text, unik | Nama tipe, misalnya `Rain` atau `Gale Warning` |
| `event_group` | text | Historical event, Warning, Watch, Advisory, Statement, atau Other |
| `origin` | text | `historical` (7 tipe) atau `nws` (52 tipe) |

## `dim_severity` (8 baris)

| `severity` | `severity_level` | Dipakai oleh |
|---|---|---|
| Unknown | 0 | Historis dan NWS |
| Other | 0 | Historis |
| Light | 1 | Historis |
| Minor | 1 | NWS |
| Moderate | 2 | Historis dan NWS |
| Heavy | 3 | Historis |
| Severe | 4 | Historis dan NWS |
| Extreme | 4 | NWS |

`severity_key` adalah primary key. `severity_level` adalah ordinal encoding. `scale` menandai skala asal; nilai yang
dipakai kedua sumber tercatat sebagai `historical`.

## `etl_load_log`
Satu baris = satu proses load, verifikasi, query, atau siklus streaming.

| Kolom | Tipe | Null | Keterangan |
|---|---|---|---|
| `log_id` | bigint, **PK** | | Nomor urut |
| `run_id` | text | | ID run ETL atau siklus streaming |
| `step` | text | | `load`, `verify`, `query`, atau `stream` |
| `object_name` | text | | Tabel atau nama query |
| `rows` | bigint | ya | Jumlah baris yang diproses |
| `status` | text | | `SUCCESS` atau `FAILED` |
| `started_at`, `finished_at` | timestamptz | | Waktu mulai dan selesai |
| `seconds` | numeric | | Durasi dalam detik |
| `message` | text | ya | Rincian atau pesan error |

## `v_weather_events` (view)
Gabungan kedua tabel fakta dengan kolom yang seragam. Kolom `source` berisi `historical` atau `nws_streaming`.
Koordinat hanya terisi untuk data historis, sedangkan `is_active` dan `snapshot_at` hanya untuk NWS.
