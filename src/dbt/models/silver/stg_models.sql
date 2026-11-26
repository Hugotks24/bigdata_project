{{ config(materialized='external', location=silver_file('stg_models'), format='parquet') }}

-- Silver: one clean row per model.
with models as (
    select *
    from {{ ref('raw_models') }}
    qualify row_number() over (partition by id order by downloads desc) = 1
),

-- Several licences on one model: keep the most restrictive one.
licenses as (
    select
        l.id,
        arg_max(l.license, c.restrictiveness) as license,
        arg_max(c.category, c.restrictiveness) as license_category,
        count(*) as license_count
    from {{ ref('model_licenses') }} as l
    left join {{ ref('license_categories') }} as c using (license)
    group by l.id
)

select
    m.id,
    m.author,
    coalesce(m.pipeline_tag, 'unspecified') as task,
    coalesce(m.library_name, 'unspecified') as library,
    coalesce(json_extract_string(m.gated, '$'), 'false') as gated,
    m.downloads as downloads_30d,
    m.downloadsAllTime as downloads_all_time,
    m.likes,
    m.createdAt as created_at,
    -- The Hub started storing creation dates on 2022-03-02: that day means "or earlier".
    m.createdAt::date = date '2022-03-02' as created_date_is_floor,
    year(m.createdAt) as created_year,
    l.license,
    case when l.id is null then 'missing' else l.license_category end as license_category,
    coalesce(l.license_count, 0) as license_count,
    m.ingest_date
from models as m
left join licenses as l using (id)
