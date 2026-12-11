-- independent reconciliation with the input ODS/DDS

with src_messages as (
    select raw_text_id
    from {{ source('ods', 'messages') }}
    where first_batch_id <= {{ as_of_date() }}
),

last_version as (
    select distinct on (h.raw_text_id) h.raw_text_id, h.is_toxic, h.is_revoked
    from {{ source('dds', 'message_labels_hist') }} h
    where h.valid_from < {{ as_of_cutoff() }}
    order by h.raw_text_id, h.valid_from desc
),

src as (
    select
        count(*)                                                        as messages,
        count(*) filter (where v.is_toxic = 1 and not v.is_revoked)     as toxic
    from src_messages m
    left join last_version v using (raw_text_id)
),

mart as (
    select sum(messages_cnt) as messages, sum(toxic_cnt) as toxic
    from {{ ref('agg_moderation_hourly') }}
)

select src.messages as src_messages, mart.messages as mart_messages,
       src.toxic    as src_toxic,    mart.toxic    as mart_toxic
from src cross join mart
where src.messages <> mart.messages
   or src.toxic    <> mart.toxic
