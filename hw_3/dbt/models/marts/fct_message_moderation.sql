{{
  config(
    materialized='table',
    indexes=[
      {'columns': ['raw_text_id'], 'unique': True},
      {'columns': ['source_platform', 'hour_ts']}
    ]
  )
}}
-- Detail mart: one row per message with its moderation label at as_of.
-- Full rebuild on every run 

{% do prev_as_of_guarded() %}

with messages as (
    select *
    from {{ source('ods', 'messages') }}
    where first_batch_id <= {{ as_of_date() }}
)

select
    m.raw_text_id,
    date_trunc('hour', m.published_at)                  as hour_ts,
    m.published_at,
    m.first_batch_id,
    m.source_platform,
    m.dataset_id,
    m.is_verified,
    l.is_toxic,
    l.toxicity_type,
    coalesce(l.is_revoked, false)                       as is_revoked,
    l.moderator,
    l.labeled_at,
    coalesce(l.n_versions, 0)                           as n_versions,
    case
        when l.raw_text_id is null then 'no_label'
        when l.is_revoked          then 'revoked'
        when l.is_toxic = 1        then 'toxic'
        when l.is_toxic = 0        then 'non_toxic'
        else 'undecided'
    end                                                 as label_status,
    m.text_length,
    m.count_profanity,
    m.text_raw,
    {{ as_of_date() }}                                  as as_of
from messages m
left join {{ ref('int_labels_as_of') }} l
    on l.raw_text_id = m.raw_text_id
