-- analytics_queries.sql – 10 query analitik untuk verifikasi dan eksplorasi data warehouse ETL (schema dw).
-- Setiap query diawali baris "-- name: <nama>" dan dijalankan oleh etl_pipeline.py (hasil + waktu dicatat).

-- name: q01_ringkasan_per_tipe
-- Jumlah event, rata-rata durasi, dan curah hujan per tipe cuaca
SELECT t.event_type, count(*) AS jumlah_event,
       round(avg(f.duration_hours_capped)::numeric, 2) AS rata_durasi_jam,
       round(avg(f.precipitation_capped)::numeric, 3) AS rata_presipitasi_in
FROM dw.fact_weather_event f JOIN dw.dim_event_type t USING (event_type_key)
GROUP BY t.event_type ORDER BY jumlah_event DESC;

-- name: q02_tren_bulanan
-- Tren jumlah event per bulan dan tipe (analisis tren berbasis waktu)
SELECT d.year, d.month, t.event_type, count(*) AS jumlah_event
FROM dw.fact_weather_event f
JOIN dw.dim_date d USING (date_key) JOIN dw.dim_event_type t USING (event_type_key)
GROUP BY d.year, d.month, t.event_type ORDER BY d.year, d.month, jumlah_event DESC;

-- name: q03_top_state_parah
-- 10 negara bagian dengan event terbanyak dan persentase event Severe/Heavy
SELECT s.state_code, s.region, count(*) AS jumlah_event,
       round(100.0 * avg((sv.severity_level >= 3)::int), 2) AS persen_parah
FROM dw.fact_weather_event f
JOIN dw.dim_location l USING (location_key) JOIN dw.dim_state s USING (state_key)
JOIN dw.dim_severity sv USING (severity_key)
GROUP BY s.state_code, s.region ORDER BY jumlah_event DESC LIMIT 10;

-- name: q04_distribusi_jam_lokal
-- Distribusi event per jam lokal dan proporsi jam sibuk
SELECT start_hour_local, count(*) AS jumlah_event, bool_or(is_rush_hour) AS termasuk_jam_sibuk
FROM dw.fact_weather_event GROUP BY start_hour_local ORDER BY start_hour_local;

-- name: q05_hari_kerja_vs_akhir_pekan
-- Perbandingan hari kerja vs akhir pekan
SELECT d.is_weekend, count(*) AS jumlah_event,
       round(avg(f.duration_hours_capped)::numeric, 2) AS rata_durasi_jam,
       round(avg(f.precipitation_capped)::numeric, 3) AS rata_presipitasi_in
FROM dw.fact_weather_event f JOIN dw.dim_date d USING (date_key)
GROUP BY d.is_weekend ORDER BY d.is_weekend;

-- name: q06_musim_x_tipe
-- Jumlah event per musim dan tipe cuaca
SELECT d.season, t.event_type, count(*) AS jumlah_event
FROM dw.fact_weather_event f
JOIN dw.dim_date d USING (date_key) JOIN dw.dim_event_type t USING (event_type_key)
GROUP BY d.season, t.event_type ORDER BY d.season, jumlah_event DESC;

-- name: q07_severity_per_region
-- Distribusi severity per wilayah (join fakta -> lokasi -> state, snowflake)
SELECT s.region, sv.severity, count(*) AS jumlah_event
FROM dw.fact_weather_event f
JOIN dw.dim_location l USING (location_key) JOIN dw.dim_state s USING (state_key)
JOIN dw.dim_severity sv USING (severity_key)
GROUP BY s.region, sv.severity, sv.severity_level ORDER BY s.region, sv.severity_level;

-- name: q08_ringkasan_outlier_imputasi
-- Kualitas data: jumlah outlier yang di-cap dan nilai yang diimputasi
SELECT count(*) AS total_event,
       count(*) FILTER (WHERE is_duration_outlier) AS outlier_durasi,
       count(*) FILTER (WHERE is_precip_outlier) AS outlier_presipitasi,
       count(*) FILTER (WHERE precip_imputed) AS presipitasi_diimputasi,
       count(*) FILTER (WHERE severity_imputed) AS severity_diimputasi
FROM dw.fact_weather_event;

-- name: q09_bandara_teraktif_dan_alert_nws
-- 10 stasiun bandara paling sering mengalami event + jumlah alert NWS aktif di negara bagiannya
SELECT l.airport_code, l.city, s.state_code, count(*) AS jumlah_event,
       max(s.nws_active_alerts) AS alert_nws_aktif_di_state
FROM dw.fact_weather_event f
JOIN dw.dim_location l USING (location_key) JOIN dw.dim_state s USING (state_key)
GROUP BY l.airport_code, l.city, s.state_code ORDER BY jumlah_event DESC LIMIT 10;

-- name: q10_alert_nws_live
-- Alert NWS live per severity dan status aktif
SELECT sv.severity, count(*) AS jumlah_alert, count(*) FILTER (WHERE a.is_active) AS sedang_aktif,
       round(avg(a.duration_hours)::numeric, 1) AS rata_durasi_jam
FROM dw.fact_nws_alert a JOIN dw.dim_severity sv USING (severity_key)
GROUP BY sv.severity, sv.severity_level ORDER BY sv.severity_level DESC;
