-- dw_schema.sql – Data warehouse hasil pipeline ETL (schema dw), pendekatan STAR / SNOWFLAKE.
--
--                       dim_date ──┐
--   dim_state ◄── dim_location ◄───┼── fact_weather_event (historis, 1 baris = 1 event cuaca)
--        ▲        dim_event_type ◄─┤
--        │        dim_severity ◄───┤
--        └──────────────────────────┴── fact_nws_alert (live NWS, 1 baris = 1 alert)
--
-- dim_location -> dim_state adalah cabang snowflake (lokasi bandara/kota -> negara bagian + enrichment NWS).
-- Dimuat ulang penuh (full refresh) setiap run ETL; etl_load_log mencatat setiap proses load.

CREATE SCHEMA IF NOT EXISTS dw;

CREATE TABLE IF NOT EXISTS dw.dim_date (
    date_key     INTEGER PRIMARY KEY,                -- yyyymmdd
    full_date    DATE NOT NULL UNIQUE,
    year         SMALLINT NOT NULL,
    quarter      SMALLINT NOT NULL,
    month        SMALLINT NOT NULL,
    month_name   TEXT NOT NULL,
    day          SMALLINT NOT NULL,
    day_of_week  SMALLINT NOT NULL,                  -- 1 = Senin ... 7 = Minggu
    day_name     TEXT NOT NULL,
    is_weekend   BOOLEAN NOT NULL,
    season       TEXT NOT NULL                       -- Winter / Spring / Summer / Fall (belahan utara)
);

CREATE TABLE IF NOT EXISTS dw.dim_state (
    state_key           SMALLINT PRIMARY KEY,
    state_code          TEXT NOT NULL UNIQUE,        -- kode 2 huruf (negara bagian atau zona laut NWS)
    region              TEXT NOT NULL,               -- wilayah Census: Northeast / Midwest / South / West / Marine
    is_marine_zone      BOOLEAN NOT NULL,
    nws_total_alerts    INTEGER NOT NULL,            -- enrichment dari sumber 2 (NWS) saat snapshot
    nws_active_alerts   INTEGER NOT NULL,
    nws_severe_alerts   INTEGER NOT NULL,
    nws_snapshot_at     TIMESTAMPTZ
);

CREATE TABLE IF NOT EXISTS dw.dim_location (
    location_key  INTEGER PRIMARY KEY,
    airport_code  TEXT NOT NULL UNIQUE,              -- stasiun cuaca bandara (natural key)
    city          TEXT NOT NULL,
    county        TEXT NOT NULL,
    zip_code      TEXT NOT NULL,
    time_zone     TEXT NOT NULL,
    latitude      DOUBLE PRECISION NOT NULL,
    longitude     DOUBLE PRECISION NOT NULL,
    state_key     SMALLINT NOT NULL REFERENCES dw.dim_state (state_key)
);

CREATE TABLE IF NOT EXISTS dw.dim_event_type (
    event_type_key  SMALLINT PRIMARY KEY,
    event_type      TEXT NOT NULL UNIQUE,
    event_group     TEXT NOT NULL,                   -- Historical event / Warning / Watch / Advisory / Statement / Other
    origin          TEXT NOT NULL                    -- historical / nws
);

CREATE TABLE IF NOT EXISTS dw.dim_severity (
    severity_key    SMALLINT PRIMARY KEY,
    severity        TEXT NOT NULL UNIQUE,
    severity_level  SMALLINT NOT NULL,               -- ordinal encoding 0 (tidak diketahui) .. 4 (paling parah)
    scale           TEXT NOT NULL                    -- historical / CAP (NWS)
);

CREATE TABLE IF NOT EXISTS dw.fact_weather_event (
    event_id                         TEXT PRIMARY KEY,
    date_key                         INTEGER  NOT NULL REFERENCES dw.dim_date (date_key),
    location_key                     INTEGER  NOT NULL REFERENCES dw.dim_location (location_key),
    event_type_key                   SMALLINT NOT NULL REFERENCES dw.dim_event_type (event_type_key),
    severity_key                     SMALLINT NOT NULL REFERENCES dw.dim_severity (severity_key),
    start_time_utc                   TIMESTAMPTZ NOT NULL,
    end_time_utc                     TIMESTAMPTZ NOT NULL,
    start_time_local                 TIMESTAMP NOT NULL,
    start_hour_local                 SMALLINT NOT NULL,
    is_rush_hour                     BOOLEAN NOT NULL,
    duration_hours                   REAL NOT NULL,
    duration_hours_capped            REAL NOT NULL,
    duration_norm                    REAL NOT NULL,   -- min-max [0,1] dari duration_hours_capped
    is_duration_outlier              BOOLEAN NOT NULL,-- IQR
    precipitation_in                 REAL NOT NULL,
    precipitation_capped             REAL NOT NULL,
    precipitation_norm               REAL NOT NULL,   -- min-max [0,1] dari precipitation_capped
    is_precip_outlier                BOOLEAN NOT NULL,-- Z-score pada log1p
    precip_rate_in_per_hour          REAL NOT NULL,
    precip_imputed                   BOOLEAN NOT NULL,
    severity_imputed                 BOOLEAN NOT NULL,
    events_same_location_month       INTEGER NOT NULL,
    hours_since_prev_event_location  REAL,            -- NULL untuk event pertama di lokasi tsb
    state_nws_active_alerts          INTEGER NOT NULL  -- hasil join dengan sumber 2
);

CREATE TABLE IF NOT EXISTS dw.fact_nws_alert (
    alert_id        TEXT PRIMARY KEY,
    date_key        INTEGER  NOT NULL REFERENCES dw.dim_date (date_key),
    state_key       SMALLINT NOT NULL REFERENCES dw.dim_state (state_key),
    event_type_key  SMALLINT NOT NULL REFERENCES dw.dim_event_type (event_type_key),
    severity_key    SMALLINT NOT NULL REFERENCES dw.dim_severity (severity_key),
    onset_utc       TIMESTAMPTZ NOT NULL,
    ends_utc        TIMESTAMPTZ,
    sent_utc        TIMESTAMPTZ,
    duration_hours  REAL,
    urgency         TEXT NOT NULL,
    certainty       TEXT NOT NULL,
    area_desc       TEXT NOT NULL,
    is_active       BOOLEAN NOT NULL,
    snapshot_at     TIMESTAMPTZ NOT NULL
);

CREATE INDEX IF NOT EXISTS idx_fwe_date      ON dw.fact_weather_event (date_key);
CREATE INDEX IF NOT EXISTS idx_fwe_location  ON dw.fact_weather_event (location_key);
CREATE INDEX IF NOT EXISTS idx_fwe_type      ON dw.fact_weather_event (event_type_key);
CREATE INDEX IF NOT EXISTS idx_fwe_severity  ON dw.fact_weather_event (severity_key);
CREATE INDEX IF NOT EXISTS idx_fna_state     ON dw.fact_nws_alert (state_key);
CREATE INDEX IF NOT EXISTS idx_dloc_state    ON dw.dim_location (state_key);

CREATE TABLE IF NOT EXISTS dw.etl_load_log (
    log_id       BIGSERIAL PRIMARY KEY,
    run_id       TEXT NOT NULL,
    step         TEXT NOT NULL,          -- load / verify / query
    object_name  TEXT NOT NULL,
    rows         BIGINT,
    status       TEXT NOT NULL,          -- SUCCESS / FAILED
    started_at   TIMESTAMPTZ NOT NULL,
    finished_at  TIMESTAMPTZ NOT NULL,
    seconds      NUMERIC(10, 3) NOT NULL,
    message      TEXT
);

-- View gabungan: event historis (ETL batch) + alert NWS (streaming) dalam satu daftar dengan kolom source.
-- Tidak menyimpan data (hemat ruang) dan selalu mengikuti isi terbaru tabel fakta.
CREATE OR REPLACE VIEW dw.v_weather_events AS
SELECT f.event_id,
       'historical'::text      AS source,
       t.event_type,
       s.severity,
       s.severity_level,
       f.start_time_utc,
       f.end_time_utc,
       st.state_code,
       st.region,
       l.city                  AS lokasi,
       l.latitude,
       l.longitude,
       NULL::boolean           AS is_active,
       NULL::timestamptz       AS snapshot_at
FROM dw.fact_weather_event f
JOIN dw.dim_event_type t USING (event_type_key)
JOIN dw.dim_severity s USING (severity_key)
JOIN dw.dim_location l USING (location_key)
JOIN dw.dim_state st ON st.state_key = l.state_key
UNION ALL
SELECT a.alert_id,
       'nws_streaming'::text,
       t.event_type,
       s.severity,
       s.severity_level,
       a.onset_utc,
       a.ends_utc,
       st.state_code,
       st.region,
       a.area_desc,
       NULL::double precision,
       NULL::double precision,
       a.is_active,
       a.snapshot_at
FROM dw.fact_nws_alert a
JOIN dw.dim_event_type t USING (event_type_key)
JOIN dw.dim_severity s USING (severity_key)
JOIN dw.dim_state st ON st.state_key = a.state_key;

-- Warehouse tidak dibuka untuk API publik Supabase (dashboard terhubung langsung via koneksi PostgreSQL)
REVOKE ALL ON SCHEMA dw FROM anon, authenticated;
