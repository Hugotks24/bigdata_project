-- Fails if the silver layer loses or invents models compared with the raw snapshot.
select raw.n as raw_models, silver.n as silver_models
from (select count(distinct id) as n from {{ ref('raw_models') }}) as raw,
     (select count(*) as n from {{ ref('stg_models') }}) as silver
where raw.n <> silver.n
