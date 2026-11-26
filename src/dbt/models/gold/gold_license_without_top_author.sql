{{ config(materialized='external', location=gold_file('gold_license_without_top_author'), format='parquet') }}

-- Sensitivity check: same shares once the author with the most models is removed.
with top_author as (
    select author, count(*) as excluded_models
    from {{ ref('stg_models') }}
    group by author
    order by excluded_models desc, author
    limit 1
),

remaining as (
    select
        s.ingest_date,
        s.license_category,
        count(*) as models,
        count(*) / sum(count(*)) over () as share_of_models
    from {{ ref('stg_models') }} as s
    where s.author is distinct from (select author from top_author)
    group by s.ingest_date, s.license_category
)

select
    r.ingest_date,
    t.author as excluded_author,
    t.excluded_models,
    r.license_category,
    r.models,
    r.share_of_models,
    o.share_of_models as share_with_all_authors
from remaining as r
cross join top_author as t
join {{ ref('gold_license_overview') }} as o using (license_category)
order by r.models desc
