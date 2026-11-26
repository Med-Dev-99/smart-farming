select
    farm_id,
    (ts at time zone 'UTC')::date as day,
    avg(temperature_c) as temperature_c,
    avg(humidity_pct) as humidity_pct,
    sum(precipitation_mm) as precipitation_mm,
    sum(et0_mm) as et0_mm,
    bool_or(is_forecast) as is_forecast,
    count(*) as hours
from {{ ref('stg_weather_hourly') }}
group by 1, 2
