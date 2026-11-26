-- The rainfed field has no irrigation system: advising water there would be wrong.
select field_id, irrigation_mm
from {{ ref('mart_irrigation_advice') }}
where not irrigated and irrigation_mm > 0
