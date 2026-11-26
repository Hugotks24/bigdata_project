-- One row per (model, declared licence tag).
select
    id,
    substr(tag, length('license:') + 1) as license
from (
    select id, unnest(tags) as tag
    from {{ ref('raw_models') }}
)
where starts_with(tag, 'license:')
