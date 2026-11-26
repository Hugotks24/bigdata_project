-- Fails unless kept models plus excluded models give back the silver total.
with kept as (
    select sum(models) as n, max(excluded_models) as excluded
    from {{ ref('gold_license_without_top_author') }}
),

expected as (
    select count(*) as n from {{ ref('stg_models') }}
)

select kept.n as kept_models, kept.excluded, expected.n as silver_models
from kept, expected
where kept.n + kept.excluded is distinct from expected.n
