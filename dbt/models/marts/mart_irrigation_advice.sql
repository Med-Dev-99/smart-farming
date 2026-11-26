-- Today's advice per field: refill the root zone when the depletion expected in 48 hours
-- (now + crop water use - forecast rain) passes the allowed depletion (FAO-56 MAD).
{% set fc = var('field_capacity_pct') %}
{% set wp = var('wilting_point_pct') %}
with latest as (
    select field_id, avg(soil_moisture_pct) as moisture_pct, max(hour) as measured_at
    from {{ ref('stg_sensor_hourly') }}
    where hour >= (select max(hour) from {{ ref('stg_sensor_hourly') }}) - interval '3 hours'
    group by 1
),
forecast as (
    select farm_id, sum(precipitation_mm) as rain_48h_mm, sum(et0_mm) as et0_48h_mm
    from {{ ref('stg_weather_hourly') }}
    where ts > now() and ts <= now() + interval '48 hours'
    group by 1
),
computed as (
    select
        f.field_id, f.farm_id, f.farm_name, f.crop, f.irrigated, f.taw_mm, f.latitude, f.longitude,
        l.measured_at,
        round(l.moisture_pct::numeric, 1) as moisture_pct,
        greatest(0, least(1, ({{ fc }} - l.moisture_pct) / ({{ fc }} - {{ wp }}))) * f.taw_mm as depletion_mm,
        {{ var('mad_fraction') }} * f.taw_mm as allowed_depletion_mm,
        coalesce(fc.rain_48h_mm, 0) as rain_48h_mm,
        f.kc * coalesce(fc.et0_48h_mm, 0) as etc_48h_mm
    from {{ ref('stg_fields') }} f
    left join latest l using (field_id)
    left join forecast fc using (farm_id)
)
select
    field_id, farm_id, farm_name, crop, irrigated, latitude, longitude, measured_at, moisture_pct,
    round(depletion_mm::numeric, 1) as depletion_mm,
    round((100 * (1 - depletion_mm / taw_mm))::numeric, 0) as available_water_pct,
    round(allowed_depletion_mm::numeric, 1) as allowed_depletion_mm,
    round(rain_48h_mm::numeric, 1) as rain_48h_mm,
    round(etc_48h_mm::numeric, 1) as etc_48h_mm,
    round(greatest(depletion_mm + etc_48h_mm - rain_48h_mm, 0)::numeric, 1) as projected_depletion_mm,
    case
        when irrigated and depletion_mm + etc_48h_mm - rain_48h_mm >= allowed_depletion_mm
            then round((depletion_mm + etc_48h_mm - rain_48h_mm)::numeric, 0)
        else 0
    end as irrigation_mm,
    case
        when moisture_pct is null then 'no recent probe data'
        when not irrigated and depletion_mm >= allowed_depletion_mm then 'rainfed: crop under water stress'
        when not irrigated then 'rainfed: no action'
        when depletion_mm + etc_48h_mm - rain_48h_mm >= allowed_depletion_mm
            then 'irrigate ' || round((depletion_mm + etc_48h_mm - rain_48h_mm)::numeric, 0) || ' mm'
        when rain_48h_mm >= etc_48h_mm and rain_48h_mm > 1 then 'no irrigation: ' || round(rain_48h_mm::numeric, 0) || ' mm of rain expected'
        else 'no irrigation needed'
    end as advice
from computed
