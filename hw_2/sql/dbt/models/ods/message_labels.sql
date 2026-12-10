{{
  config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key='raw_text_id',
    indexes=[{'columns': ['raw_text_id'], 'unique': True}]
  )
}}
-- Current moderation label of every message (one row per raw_text_id).
-- Increment rules:
--   * newest decision by business time labeled_at wins (inside the batch and against stored state);
--   * an event older than the stored one is a late arrival -> ignored (raw still keeps it);
--   * REVOKE -> label withdrawn: is_toxic / toxicity_type = null, is_revoked = true;
--   * replay of a batch: same labeled_at is not newer -> nothing changes.
with valid as (
    select *
    from {{ ref('int_labels_checked') }}
    where reject_reason is null
      and {{ batch_filter('batch_id') }}
),

latest as (
    select
        *,
        row_number() over (partition by raw_text_id order by labeled_at desc, label_event_id desc) as rn
    from valid
)

select
    l.raw_text_id,
    case when l.op = 'REVOKE' then null else l.is_toxic end          as is_toxic,
    case when l.op = 'REVOKE' then null else l.toxicity_type end     as toxicity_type,
    (l.op = 'REVOKE')                                                as is_revoked,
    l.moderator,
    l.labeled_at,
    l.label_event_id,
    l.batch_id,
    now()                                                            as updated_at
from latest l
{% if is_incremental() %}
left join {{ this }} t
    on t.raw_text_id = l.raw_text_id
{% endif %}
where l.rn = 1
{% if is_incremental() %}
  and (t.raw_text_id is null or l.labeled_at > t.labeled_at)
{% endif %}
