-- What each crop needs: 10th, 50th and 90th percentile of every variable in the dataset (long format).
with long as (
    select crop, 'n_kg_ha' as variable, n_kg_ha::double precision as value from {{ ref('stg_crop_samples') }}
    union all select crop, 'p_kg_ha', p_kg_ha from {{ ref('stg_crop_samples') }}
    union all select crop, 'k_kg_ha', k_kg_ha from {{ ref('stg_crop_samples') }}
    union all select crop, 'temperature_c', temperature_c from {{ ref('stg_crop_samples') }}
    union all select crop, 'humidity_pct', humidity_pct from {{ ref('stg_crop_samples') }}
    union all select crop, 'ph', ph from {{ ref('stg_crop_samples') }}
    union all select crop, 'rainfall_mm', rainfall_mm from {{ ref('stg_crop_samples') }}
)
select
    crop,
    variable,
    percentile_cont(0.1) within group (order by value) as p10,
    percentile_cont(0.5) within group (order by value) as p50,
    percentile_cont(0.9) within group (order by value) as p90,
    count(*) as samples
from long
group by 1, 2
