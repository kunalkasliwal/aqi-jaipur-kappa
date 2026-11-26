-- ============================================================================
-- Jaipur AQI Lambda Architecture - PostgreSQL Serving Layer Schema
-- ============================================================================
-- Exposes:
--   1. batch_station_5m           (Batch layer authoritative output)
--   2. speed_station_5m           (Speed layer real-time output)
--   3. batch_runs                 (Watermark cutoff metadata for merge)
--   4. historical_jaipur_baseline (1-year real Jaipur Open-Meteo baseline)
--   5. unified_station_5m   [VIEW](Single merged output: batch < cutoff, speed >= cutoff)
--   6. unified_vs_historical[VIEW](Single unified output compared with historical baseline)
--   7. unified_city_summary [VIEW](Single city-wide KPI row for dashboard cards)
--   8. unified_alerts       [VIEW](Single active alert view, Poor/Very Poor/Severe)
-- ============================================================================

CREATE TABLE IF NOT EXISTS batch_runs (
    run_id              SERIAL PRIMARY KEY,
    started_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    completed_at        TIMESTAMPTZ,
    cutoff_ts           TIMESTAMPTZ NOT NULL,
    hours_processed     INTEGER NOT NULL DEFAULT 0,
    records_read        BIGINT NOT NULL DEFAULT 0,
    windows_written     BIGINT NOT NULL DEFAULT 0,
    status              TEXT NOT NULL CHECK (status IN ('RUNNING', 'SUCCESS', 'FAILED')),
    notes               TEXT
);

CREATE INDEX IF NOT EXISTS idx_batch_runs_status_cutoff
    ON batch_runs (status, cutoff_ts DESC);

-- Batch layer 5-minute tumbling window aggregates (authoritative up to cutoff_ts)
CREATE TABLE IF NOT EXISTS batch_station_5m (
    station_id          TEXT NOT NULL,
    station_name        TEXT NOT NULL,
    zone                TEXT NOT NULL,
    lat                 DOUBLE PRECISION NOT NULL,
    lon                 DOUBLE PRECISION NOT NULL,
    window_start        TIMESTAMPTZ NOT NULL,
    window_end          TIMESTAMPTZ NOT NULL,
    avg_pm25            DOUBLE PRECISION,
    avg_pm10            DOUBLE PRECISION,
    avg_no2             DOUBLE PRECISION,
    avg_so2             DOUBLE PRECISION,
    avg_o3              DOUBLE PRECISION,
    avg_co              DOUBLE PRECISION,
    avg_temp_c          DOUBLE PRECISION,
    avg_humidity_pct    DOUBLE PRECISION,
    event_count         INTEGER NOT NULL,
    indicative_aqi      INTEGER NOT NULL,
    dominant_pollutant  TEXT NOT NULL,
    aqi_category        TEXT NOT NULL,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (station_id, window_start)
);

CREATE INDEX IF NOT EXISTS idx_batch_window_start ON batch_station_5m (window_start DESC);

-- Speed layer 5-minute tumbling window aggregates (fills >= cutoff_ts)
CREATE TABLE IF NOT EXISTS speed_station_5m (
    station_id          TEXT NOT NULL,
    station_name        TEXT NOT NULL,
    zone                TEXT NOT NULL,
    lat                 DOUBLE PRECISION NOT NULL,
    lon                 DOUBLE PRECISION NOT NULL,
    window_start        TIMESTAMPTZ NOT NULL,
    window_end          TIMESTAMPTZ NOT NULL,
    avg_pm25            DOUBLE PRECISION,
    avg_pm10            DOUBLE PRECISION,
    avg_no2             DOUBLE PRECISION,
    avg_so2             DOUBLE PRECISION,
    avg_o3              DOUBLE PRECISION,
    avg_co              DOUBLE PRECISION,
    avg_temp_c          DOUBLE PRECISION,
    avg_humidity_pct    DOUBLE PRECISION,
    event_count         INTEGER NOT NULL,
    indicative_aqi      INTEGER NOT NULL,
    dominant_pollutant  TEXT NOT NULL,
    aqi_category        TEXT NOT NULL,
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (station_id, window_start)
);

CREATE INDEX IF NOT EXISTS idx_speed_window_start ON speed_station_5m (window_start DESC);

-- Audit table for events arriving beyond the Spark Structured Streaming watermark
CREATE TABLE IF NOT EXISTS late_events_audit (
    event_id            TEXT PRIMARY KEY,
    station_id          TEXT NOT NULL,
    source_type         TEXT NOT NULL,
    event_time          TIMESTAMPTZ NOT NULL,
    ingest_time         TIMESTAMPTZ NOT NULL,
    delay_seconds       INTEGER NOT NULL,
    observed_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Audit table for split-write (S3 vs Kafka) parity checks
CREATE TABLE IF NOT EXISTS reconciliation_audit (
    audit_id            SERIAL PRIMARY KEY,
    partition_key       TEXT NOT NULL,
    s3_event_count      BIGINT NOT NULL,
    kafka_event_count   BIGINT NOT NULL,
    delta_count         BIGINT NOT NULL,
    status              TEXT NOT NULL,
    checked_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Raw 1-year Jaipur historical hourly dataset (from Open-Meteo Archive)
CREATE TABLE IF NOT EXISTS historical_jaipur_hourly (
    timestamp_utc       TIMESTAMPTZ PRIMARY KEY,
    pm25                DOUBLE PRECISION,
    pm10                DOUBLE PRECISION,
    no2                 DOUBLE PRECISION,
    so2                 DOUBLE PRECISION,
    o3                  DOUBLE PRECISION,
    co_mg_m3            DOUBLE PRECISION,
    temperature_c       DOUBLE PRECISION,
    humidity_pct        DOUBLE PRECISION,
    indicative_aqi      INTEGER NOT NULL,
    aqi_category        TEXT NOT NULL
);

-- Pre-aggregated Jaipur historical baseline by (month, hour_utc)
CREATE TABLE IF NOT EXISTS historical_jaipur_baseline (
    month_num           INTEGER NOT NULL,
    hour_utc            INTEGER NOT NULL,
    sample_days         INTEGER NOT NULL,
    hist_avg_pm25       DOUBLE PRECISION,
    hist_avg_pm10       DOUBLE PRECISION,
    hist_avg_no2        DOUBLE PRECISION,
    hist_avg_so2        DOUBLE PRECISION,
    hist_avg_o3         DOUBLE PRECISION,
    hist_avg_co         DOUBLE PRECISION,
    hist_avg_aqi        DOUBLE PRECISION,
    hist_p90_aqi        DOUBLE PRECISION,
    PRIMARY KEY (month_num, hour_utc)
);

-- ============================================================================
-- SINGLE UNIFIED SERVING VIEWS (Dashboard queries ONLY these unified views)
-- ============================================================================
-- Batch is authoritative for window_start < last completed batch cutoff_ts.
-- Speed fills ONLY window_start >= last completed batch cutoff_ts.
-- Zero double counting at the boundary.
CREATE OR REPLACE VIEW unified_station_5m AS
WITH cutoff AS (
    SELECT COALESCE(MAX(cutoff_ts), TIMESTAMPTZ '1970-01-01 00:00:00+00') AS ts
    FROM batch_runs
    WHERE status = 'SUCCESS'
)
SELECT
    b.station_id,
    b.station_name,
    b.zone,
    b.lat,
    b.lon,
    b.window_start,
    b.window_end,
    b.avg_pm25,
    b.avg_pm10,
    b.avg_no2,
    b.avg_so2,
    b.avg_o3,
    b.avg_co,
    b.avg_temp_c,
    b.avg_humidity_pct,
    b.event_count,
    b.indicative_aqi,
    b.dominant_pollutant,
    b.aqi_category,
    'batch'::TEXT AS serving_source,
    b.updated_at
FROM batch_station_5m b, cutoff c
WHERE b.window_start < c.ts

UNION ALL

SELECT
    s.station_id,
    s.station_name,
    s.zone,
    s.lat,
    s.lon,
    s.window_start,
    s.window_end,
    s.avg_pm25,
    s.avg_pm10,
    s.avg_no2,
    s.avg_so2,
    s.avg_o3,
    s.avg_co,
    s.avg_temp_c,
    s.avg_humidity_pct,
    s.event_count,
    s.indicative_aqi,
    s.dominant_pollutant,
    s.aqi_category,
    'speed'::TEXT AS serving_source,
    s.updated_at
FROM speed_station_5m s, cutoff c
WHERE s.window_start >= c.ts;

-- Unified view joined with Jaipur 1-year historical baseline for the same month & hour
CREATE OR REPLACE VIEW unified_vs_historical AS
SELECT
    u.*,
    h.hist_avg_pm25,
    h.hist_avg_pm10,
    h.hist_avg_no2,
    h.hist_avg_aqi,
    h.hist_p90_aqi,
    ROUND((u.indicative_aqi - COALESCE(h.hist_avg_aqi, u.indicative_aqi))::NUMERIC, 1) AS aqi_delta_vs_hist,
    CASE
        WHEN COALESCE(h.hist_avg_aqi, 0) > 0
        THEN ROUND((((u.indicative_aqi - h.hist_avg_aqi) / h.hist_avg_aqi) * 100.0)::NUMERIC, 1)
        ELSE 0.0
    END AS aqi_pct_vs_hist
FROM unified_station_5m u
LEFT JOIN historical_jaipur_baseline h
    ON EXTRACT(MONTH FROM u.window_start AT TIME ZONE 'UTC')::INTEGER = h.month_num
   AND EXTRACT(HOUR  FROM u.window_start AT TIME ZONE 'UTC')::INTEGER = h.hour_utc;

-- Single City-Wide KPI View (latest window per station merged into 1 city snapshot)
CREATE OR REPLACE VIEW unified_city_summary AS
WITH latest_per_station AS (
    SELECT DISTINCT ON (station_id)
        *
    FROM unified_vs_historical
    ORDER BY station_id, window_start DESC
)
SELECT
    COUNT(*) AS active_stations,
    MAX(window_start) AS latest_window_start,
    ROUND(AVG(indicative_aqi)::NUMERIC, 1) AS city_avg_aqi,
    MAX(indicative_aqi) AS city_max_aqi,
    ROUND(AVG(avg_pm25)::NUMERIC, 1) AS city_avg_pm25,
    ROUND(AVG(avg_pm10)::NUMERIC, 1) AS city_avg_pm10,
    ROUND(AVG(hist_avg_aqi)::NUMERIC, 1) AS hist_baseline_aqi,
    ROUND(AVG(aqi_delta_vs_hist)::NUMERIC, 1) AS city_delta_vs_hist,
    SUM(event_count) AS latest_window_events,
    COUNT(*) FILTER (WHERE serving_source = 'batch') AS batch_backed_stations,
    COUNT(*) FILTER (WHERE serving_source = 'speed') AS speed_backed_stations
FROM latest_per_station;

-- Single Active Alerts View (Poor / Very Poor / Severe windows)
CREATE OR REPLACE VIEW unified_alerts AS
SELECT
    station_id,
    station_name,
    zone,
    window_start,
    window_end,
    indicative_aqi,
    dominant_pollutant,
    aqi_category,
    avg_pm25,
    avg_pm10,
    serving_source
FROM unified_station_5m
WHERE indicative_aqi > 200
ORDER BY window_start DESC, indicative_aqi DESC;
