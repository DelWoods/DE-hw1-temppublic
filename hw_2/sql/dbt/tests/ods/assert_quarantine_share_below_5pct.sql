-- a batch where more than 5% of the records are rejected means a broken source, not a few bad rows
with batch_size as (
    select
        (select count(*) from {{ source('raw', 'messages') }} where batch_id = '{{ var("batch_id") }}'::date)
      + (select count(*) from {{ source('raw', 'labels') }}   where batch_id = '{{ var("batch_id") }}'::date) as total
),
rejected as (
    select count(*) as cnt from {{ ref('quarantine') }} where batch_id = '{{ var("batch_id") }}'::date
)
select r.cnt as rejected, b.total
from rejected r cross join batch_size b
where r.cnt > 0.05 * b.total
