-- manual_test_input.sql – UJI COBA input manual ke data warehouse (schema dw), untuk demo Metabase.
-- Jalankan di Supabase > SQL Editor. Data uji ditandai event_id berawalan 'MANUAL-' agar mudah dicari & dihapus.
-- Catatan: baris ini TIDAK melewati pipeline (tanpa cleaning/validasi) dan akan hilang bila ETL dijalankan ulang
-- (full refresh). Untuk data sungguhan, masukkan lewat sumber data lalu jalankan pipeline.

-- 0) pastikan tanggal hari ini ada di dim_date (foreign key date_key)
INSERT INTO dw.dim_date (date_key, full_date, year, quarter, month, month_name, day, day_of_week, day_name,
                         is_weekend, season)
SELECT to_char(d, 'YYYYMMDD')::int, d, extract(year FROM d), extract(quarter FROM d), extract(month FROM d),
       trim(to_char(d, 'Month')), extract(day FROM d), extract(isodow FROM d), trim(to_char(d, 'Day')),
       extract(isodow FROM d) >= 6,
       CASE WHEN extract(month FROM d) IN (12, 1, 2) THEN 'Winter' WHEN extract(month FROM d) IN (3, 4, 5) THEN 'Spring'
            WHEN extract(month FROM d) IN (6, 7, 8) THEN 'Summer' ELSE 'Fall' END
FROM (SELECT current_date AS d) x
ON CONFLICT (date_key) DO NOTHING;

-- 1) TAMBAH 1 event uji: salju lebat di New York (bandara JFK) hari ini, 2 jam, presipitasi 0,3 inci
INSERT INTO dw.fact_weather_event (
    event_id, date_key, location_key, event_type_key, severity_key,
    start_time_utc, end_time_utc, start_time_local, start_hour_local, is_rush_hour,
    duration_hours, duration_hours_capped, duration_norm, is_duration_outlier,
    precipitation_in, precipitation_capped, precipitation_norm, is_precip_outlier,
    precip_rate_in_per_hour, precip_imputed, severity_imputed,
    events_same_location_month, hours_since_prev_event_location, state_nws_active_alerts)
SELECT
    'MANUAL-TEST-001',                                   -- event_id (kunci unik)
    to_char(current_date, 'YYYYMMDD')::int,              -- date_key: tanggal hari ini (harus ada di dim_date)
    (SELECT location_key   FROM dw.dim_location   WHERE airport_code = 'KJFK'),
    (SELECT event_type_key FROM dw.dim_event_type WHERE event_type   = 'Snow'),
    (SELECT severity_key   FROM dw.dim_severity   WHERE severity     = 'Heavy'),
    now() - interval '2 hours', now(),                   -- start/end (UTC)
    (now() - interval '2 hours') AT TIME ZONE 'America/New_York',
    extract(hour FROM (now() - interval '2 hours') AT TIME ZONE 'America/New_York')::int,
    false,                                               -- is_rush_hour
    2, 2, 0.74, false,                                   -- durasi (jam), durasi cap, durasi norm [0,1], outlier?
    0.3, 0.3, 0.5, false,                                -- presipitasi, cap, norm [0,1], outlier?
    0.15, false, false,                                  -- laju presipitasi, imputasi?
    1, NULL, 0;                                          -- event di lokasi bulan ini, jam sejak event sebelumnya, alert NWS state

-- 2) CEK di Supabase (harus muncul dengan source = 'historical')
SELECT * FROM dw.v_weather_events WHERE event_id LIKE 'MANUAL-%';

-- 3) HAPUS data uji setelah selesai
-- DELETE FROM dw.fact_weather_event WHERE event_id LIKE 'MANUAL-%';
