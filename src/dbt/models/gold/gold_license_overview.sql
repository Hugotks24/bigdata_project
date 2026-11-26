{{ config(materialized='external', location=gold_file('gold_license_overview'), format='parquet') }}

-- Share of each licence category, by number of models and weighted by downloads.
select
    ingest_date,
    license_category,
    count(*) as models,
    count(*) / sum(count(*)) over () as share_of_models,
    sum(downloads_30d) as downloads_30d,
    sum(downloads_30d) / sum(sum(downloads_30d)) over () as share_of_downloads
from {{ ref('stg_models') }}
group by ingest_date, license_category
order by models desc
