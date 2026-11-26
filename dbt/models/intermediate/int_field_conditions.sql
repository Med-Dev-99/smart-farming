-- Each field's measured conditions, in the units of the crop dataset (long format):
-- nutrients and pH from the soil probe (30 days), climate from observed weather.
with soil as (
    select field_id, avg(n_kg_ha) as n_kg_ha, avg(p_kg_ha) as p_kg_ha, avg(k_kg_ha) as k_kg_ha, avg(ph) as ph
    from {{ ref('int_field_daily_soil') }}
    where day >= current_date - 30
    group by 1
),
climate as (
    select farm_id,
        avg(temperature_c) filter (where day >= current_date - 30) as temperature_c,
        avg(humidity_pct) filter (where day >= current_date - 30) as humidity_pct,
        sum(precipitation_mm) as rainfall_mm
    from {{ ref('int_weather_daily') }}
    where not is_forecast
    group by 1
),
wide as (
    select f.field_id, s.n_kg_ha, s.p_kg_ha, s.k_kg_ha, s.ph, c.temperature_c, c.humidity_pct, c.rainfall_mm
    from {{ ref('stg_fields') }} f
    join soil s using (field_id)
    join climate c using (farm_id)
)
select field_id, 'n_kg_ha' as variable, n_kg_ha as value from wide
union all select field_id, 'p_kg_ha', p_kg_ha from wide
union all select field_id, 'k_kg_ha', k_kg_ha from wide
union all select field_id, 'temperature_c', temperature_c from wide
union all select field_id, 'humidity_pct', humidity_pct from wide
union all select field_id, 'ph', ph from wide
union all select field_id, 'rainfall_mm', rainfall_mm from wide
