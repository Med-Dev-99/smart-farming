-- Raw layer written by the edge gateway and the weather loader; dbt builds everything else.
\connect farm
CREATE EXTENSION IF NOT EXISTS timescaledb;
CREATE SCHEMA raw;

CREATE TABLE raw.sensor_readings (
    device_id         text             NOT NULL,
    farm_id           text             NOT NULL,
    field_id          text             NOT NULL,
    ts                timestamptz      NOT NULL,
    soil_moisture_pct double precision NOT NULL,
    soil_temp_c       double precision NOT NULL,
    ec_ds_m           double precision NOT NULL,
    n_kg_ha           double precision NOT NULL,
    p_kg_ha           double precision NOT NULL,
    k_kg_ha           double precision NOT NULL,
    ph                double precision NOT NULL,
    battery_v         real,
    rssi_dbm          integer,
    imputed           boolean          NOT NULL DEFAULT false,  -- filled by the gateway (short gap)
    suspect           boolean          NOT NULL DEFAULT false,  -- spike flagged by the gateway
    received_at       timestamptz      NOT NULL DEFAULT now()
);
SELECT create_hypertable('raw.sensor_readings', by_range('ts', INTERVAL '1 day'));
CREATE UNIQUE INDEX sensor_readings_device_ts ON raw.sensor_readings (device_id, ts);

-- Columnar compression for chunks older than a week (segment by device, newest first).
ALTER TABLE raw.sensor_readings SET (
    timescaledb.compress,
    timescaledb.compress_segmentby = 'device_id',
    timescaledb.compress_orderby = 'ts DESC'
);
SELECT add_compression_policy('raw.sensor_readings', INTERVAL '7 days');

-- Hourly rollup, refreshed every 5 minutes and real-time on top (latest hour included).
CREATE MATERIALIZED VIEW raw.sensor_hourly WITH (timescaledb.continuous, timescaledb.materialized_only = false) AS
SELECT time_bucket(INTERVAL '1 hour', ts) AS hour,
       device_id, farm_id, field_id,
       avg(soil_moisture_pct) FILTER (WHERE NOT suspect) AS soil_moisture_pct,
       min(soil_moisture_pct) FILTER (WHERE NOT suspect) AS soil_moisture_min_pct,
       max(soil_moisture_pct) FILTER (WHERE NOT suspect) AS soil_moisture_max_pct,
       avg(soil_temp_c) AS soil_temp_c,
       avg(ec_ds_m) AS ec_ds_m,
       avg(n_kg_ha) AS n_kg_ha,
       avg(p_kg_ha) AS p_kg_ha,
       avg(k_kg_ha) AS k_kg_ha,
       avg(ph) AS ph,
       min(battery_v) AS battery_v,
       count(*) AS readings,
       count(*) FILTER (WHERE imputed) AS imputed_readings,
       count(*) FILTER (WHERE suspect) AS suspect_readings
FROM raw.sensor_readings
GROUP BY 1, 2, 3, 4
WITH NO DATA;
SELECT add_continuous_aggregate_policy('raw.sensor_hourly',
    start_offset => INTERVAL '40 days', end_offset => INTERVAL '1 hour', schedule_interval => INTERVAL '5 minutes');

CREATE TABLE raw.quarantine (
    id          bigserial PRIMARY KEY,
    received_at timestamptz NOT NULL,
    topic       text        NOT NULL,
    payload     text        NOT NULL,
    reason      text        NOT NULL
);

CREATE TABLE raw.device_gaps (
    id               bigserial PRIMARY KEY,
    device_id        text        NOT NULL,
    field_id         text        NOT NULL,
    gap_start        timestamptz NOT NULL,
    gap_end          timestamptz NOT NULL,
    missing_readings integer     NOT NULL,
    recorded_at      timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE raw.device_health (
    device_id        text PRIMARY KEY,
    field_id         text        NOT NULL,
    last_reading_at  timestamptz NOT NULL,
    last_received_at timestamptz NOT NULL,
    battery_v        real,
    rssi_dbm         integer
);

CREATE TABLE raw.weather_hourly (
    farm_id          text             NOT NULL,
    ts               timestamptz      NOT NULL,
    temperature_c    double precision NOT NULL,
    humidity_pct     double precision NOT NULL,
    precipitation_mm double precision NOT NULL,
    et0_mm           double precision NOT NULL,
    is_forecast      boolean          NOT NULL,
    loaded_at        timestamptz      NOT NULL DEFAULT now(),
    PRIMARY KEY (farm_id, ts)
);

CREATE SCHEMA analytics;
