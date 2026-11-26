select
    field_id,
    farm_id,
    farm_name,
    commune,
    latitude,
    longitude,
    device_id,
    crop,
    area_ha,
    soil,
    taw_mm,
    irrigated,
    kc
from {{ ref('fields') }}
