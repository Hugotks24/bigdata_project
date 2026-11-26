-- Fails if any gold table does not add up to the number of silver models.
with expected as (
    select count(*) as n from {{ ref('stg_models') }}
),

totals as (
    select 'overview' as gold_table, sum(models) as n from {{ ref('gold_license_overview') }}
    union all
    select 'by_task', sum(models) from {{ ref('gold_license_by_task') }}
    union all
    select 'by_year', sum(models) from {{ ref('gold_license_by_year') }}
)

select totals.gold_table, totals.n as gold_models, expected.n as silver_models
from totals, expected
where totals.n is distinct from expected.n
