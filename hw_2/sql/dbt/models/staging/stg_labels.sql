-- typed label events, one row per (batch, label_event_id)
with src as (
    select
        l.*,
        row_number() over (partition by batch_id, label_event_id order by id desc) as rn
    from {{ source('raw', 'labels') }} l
)

select
    batch_id,
    label_event_id::bigint                              as label_event_id,
    (payload->>'raw_text_id')::bigint                   as raw_text_id,
    upper(trim(payload->>'op'))                         as op,
    (payload->>'is_toxic')::smallint                    as is_toxic,
    nullif(trim(payload->>'toxicity_type'), '')         as toxicity_type,
    payload->>'moderator'                               as moderator,
    (payload->>'labeled_at')::timestamp                 as labeled_at,      -- business time of the decision
    (payload->>'published_at')::timestamp               as published_at,    -- when the source exposed it
    row_hash
from src
where rn = 1
