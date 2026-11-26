-- Every field with probe data gets a full ranking of the 22 crops.
select field_id, count(*) as crops
from {{ ref('mart_crop_suitability') }}
group by field_id
having count(*) <> 22 or min(rank) <> 1
