select
    farm_id,
    ts,
    temperature_c,
    humidity_pct,
    precipitation_mm,
    et0_mm,
    is_forecast
from {{ source('raw', 'weather_hourly') }}
