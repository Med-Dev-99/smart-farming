select
    field_id,
    device_id,
    (hour at time zone 'UTC')::date as day,
    avg(soil_moisture_pct) as moisture_pct,
    min(soil_moisture_min_pct) as moisture_min_pct,
    avg(soil_temp_c) as soil_temp_c,
    avg(ec_ds_m) as ec_ds_m,
    avg(n_kg_ha) as n_kg_ha,
    avg(p_kg_ha) as p_kg_ha,
    avg(k_kg_ha) as k_kg_ha,
    avg(ph) as ph,
    sum(readings) as readings,
    sum(imputed_readings) as imputed_readings,
    sum(suspect_readings) as suspect_readings
from {{ ref('stg_sensor_hourly') }}
group by 1, 2, 3
