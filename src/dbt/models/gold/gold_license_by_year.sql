{{ config(materialized='external', location=gold_file('gold_license_by_year'), format='parquet') }}

-- Licence categories by creation year. 2022 also holds every older model (floor date).
with models as (
    select
        ingest_date,
        license_category,
        case when created_year <= 2022 then '<=2022' else created_year::varchar end as created_period
    from {{ ref('stg_models') }}
)

select
    ingest_date,
    created_period,
    license_category,
    count(*) as models,
    sum(count(*)) over (partition by created_period) as period_models,
    count(*) / sum(count(*)) over (partition by created_period) as share_in_period
from models
group by ingest_date, created_period, license_category
order by created_period, models desc
