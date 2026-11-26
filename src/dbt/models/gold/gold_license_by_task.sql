{{ config(materialized='external', location=gold_file('gold_license_by_task'), format='parquet') }}

-- Licence categories inside each task. task_models tells how much a share can be trusted.
select
    ingest_date,
    task,
    license_category,
    count(*) as models,
    sum(count(*)) over (partition by task) as task_models,
    count(*) / sum(count(*)) over (partition by task) as share_in_task
from {{ ref('stg_models') }}
group by ingest_date, task, license_category
order by task_models desc, task, models desc
