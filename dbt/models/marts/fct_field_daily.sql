-- One row per field and day (observed history and the 7-day forecast):
-- crop water use (ETc = Kc x ET0, FAO-56) next to what the soil probe measured.
{% set fc = var('field_capacity_pct') %}
{% set wp = var('wilting_point_pct') %}
with days as (
    select f.field_id, f.farm_id, f.crop, f.kc, f.taw_mm, f.irrigated,
           w.day, w.temperature_c, w.humidity_pct, w.precipitation_mm, w.et0_mm, w.is_forecast
    from {{ ref('stg_fields') }} f
    join {{ ref('int_weather_daily') }} w using (farm_id)
)
select
    d.field_id,
    d.farm_id,
    d.day,
    d.crop,
    d.is_forecast,
    round(d.temperature_c::numeric, 1) as temperature_c,
    round(d.humidity_pct::numeric, 1) as humidity_pct,
    round(d.precipitation_mm::numeric, 1) as precipitation_mm,
    round(d.et0_mm::numeric, 2) as et0_mm,
    round((d.kc * d.et0_mm)::numeric, 2) as etc_mm,
    round(s.moisture_pct::numeric, 1) as moisture_pct,
    round(s.moisture_min_pct::numeric, 1) as moisture_min_pct,
    -- root-zone depletion from the probe: 0 at field capacity, all available water at the wilting point
    round((greatest(0, least(1, ({{ fc }} - s.moisture_pct) / ({{ fc }} - {{ wp }}))) * d.taw_mm)::numeric, 1) as depletion_mm,
    s.moisture_min_pct < {{ fc }} - ({{ fc }} - {{ wp }}) * {{ var('mad_fraction') }} as water_stress,
    round(s.n_kg_ha::numeric, 1) as n_kg_ha,
    round(s.p_kg_ha::numeric, 1) as p_kg_ha,
    round(s.k_kg_ha::numeric, 1) as k_kg_ha,
    round(s.ph::numeric, 2) as ph,
    round(s.ec_ds_m::numeric, 2) as ec_ds_m,
    s.readings,
    s.imputed_readings,
    s.suspect_readings
from days d
left join {{ ref('int_field_daily_soil') }} s on s.field_id = d.field_id and s.day = d.day
