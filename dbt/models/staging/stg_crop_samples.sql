-- The Crop Recommendation dataset in the platform's units and names.
select
    label as crop,
    n as n_kg_ha,
    p as p_kg_ha,
    k as k_kg_ha,
    temperature as temperature_c,
    humidity as humidity_pct,
    ph,
    rainfall as rainfall_mm
from {{ ref('crop_recommendation') }}
