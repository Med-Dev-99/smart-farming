-- How well each field's measured conditions fit each crop's profile.
-- Per variable: 1 inside the crop's p10..p90 range, decreasing with the distance outside it.
with scored as (
    select
        c.field_id,
        p.crop,
        c.variable,
        c.value,
        p.p10,
        p.p90,
        case
            when c.value between p.p10 and p.p90 then 1.0
            else greatest(0, 1 - least(abs(c.value - p.p10), abs(c.value - p.p90)) / nullif(p.p90 - p.p10, 0))
        end as fit
    from {{ ref('int_field_conditions') }} c
    join {{ ref('int_crop_profiles') }} p using (variable)
),
per_crop as (
    select
        field_id,
        crop,
        round(avg(fit)::numeric, 3) as suitability,
        string_agg(case when fit < 1 then variable end, ', ' order by fit) as limiting_factors
    from scored
    group by 1, 2
)
select
    s.field_id,
    s.crop,
    s.suitability,
    s.limiting_factors,
    rank() over (partition by s.field_id order by s.suitability desc, s.crop) as rank,
    s.crop = f.crop as is_current_crop
from per_crop s
join {{ ref('stg_fields') }} f using (field_id)
