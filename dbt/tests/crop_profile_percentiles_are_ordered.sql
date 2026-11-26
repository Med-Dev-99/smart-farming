select crop, variable, p10, p50, p90
from {{ ref('int_crop_profiles') }}
where not (p10 <= p50 and p50 <= p90)
