-- Probe health: is every device reporting, and can its data be trusted?
with h24 as (
    select device_id, sum(readings) as readings_24h
    from {{ ref('stg_sensor_hourly') }}
    where hour >= now() - interval '24 hours'
    group by 1
),
d7 as (
    select device_id,
        sum(readings) as readings_7d,
        sum(imputed_readings) as imputed_7d,
        sum(suspect_readings) as suspect_7d,
        -- a stuck sensor: several readings in an hour, all with the same moisture
        count(*) filter (where readings >= 3 and soil_moisture_min_pct = soil_moisture_max_pct) as flatline_hours_7d
    from {{ ref('stg_sensor_hourly') }}
    where hour >= now() - interval '7 days'
    group by 1
),
gaps as (
    select device_id, count(*) as gaps_7d, sum(missing_readings) as missing_readings_7d
    from {{ source('raw', 'device_gaps') }}
    where gap_start >= now() - interval '7 days'
    group by 1
)
select
    f.device_id,
    f.field_id,
    f.farm_name,
    h.last_reading_at,
    round(extract(epoch from now() - h.last_reading_at)::numeric / 60, 1) as minutes_since_last,
    h.battery_v,
    h.rssi_dbm,
    coalesce(h24.readings_24h, 0) as readings_24h,
    coalesce(d7.imputed_7d, 0) as imputed_7d,
    round((coalesce(d7.imputed_7d, 0)::numeric / nullif(d7.readings_7d, 0)), 4) as imputed_share_7d,
    coalesce(d7.suspect_7d, 0) as suspect_7d,
    coalesce(d7.flatline_hours_7d, 0) as flatline_hours_7d,
    coalesce(g.gaps_7d, 0) as gaps_7d,
    coalesce(g.missing_readings_7d, 0) as missing_readings_7d,
    case
        when h.last_reading_at is null or h.last_reading_at < now() - interval '30 minutes' then 'offline'
        -- about 3 dropouts a week is normal for these probes; twice that, or a stuck sensor, is not
        when coalesce(d7.flatline_hours_7d, 0) > 0 or coalesce(g.gaps_7d, 0) >= 6 then 'degraded'
        else 'ok'
    end as status
from {{ ref('stg_fields') }} f
left join {{ source('raw', 'device_health') }} h using (device_id)
left join h24 using (device_id)
left join d7 using (device_id)
left join gaps g using (device_id)
