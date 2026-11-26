-- One row per probe and hour (spikes flagged by the gateway are excluded from moisture averages).
select
    hour,
    device_id,
    farm_id,
    field_id,
    soil_moisture_pct,
    soil_moisture_min_pct,
    soil_moisture_max_pct,
    soil_temp_c,
    ec_ds_m,
    n_kg_ha,
    p_kg_ha,
    k_kg_ha,
    ph,
    battery_v,
    readings,
    imputed_readings,
    suspect_readings
from {{ source('raw', 'sensor_hourly') }}
