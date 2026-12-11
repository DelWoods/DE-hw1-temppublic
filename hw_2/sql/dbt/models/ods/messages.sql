{{
  config(
    materialized='incremental',
    incremental_strategy='append',
    indexes=[{'columns': ['raw_text_id'], 'unique': True}]
  )
}}
-- One row per message. The feed is append-only (a posted text never changes),
-- so the increment = keys not seen before; re-sent duplicates and replays add nothing.
with batch as (
    select
        s.*,
        -- the same message re-sent in several batches: the first publication wins
        row_number() over (partition by raw_text_id order by published_at, batch_id) as rn
    from {{ ref('stg_messages') }} s
    where {{ batch_filter('s.batch_id') }}
      and s.raw_text_id is not null
      and s.reject_reason is null
)

select
    raw_text_id,
    dataset_id,
    source_platform,
    is_verified,
    text_raw,
    text_length,
    count_spp,
    count_rpp,
    count_profanity,
    has_emoji,
    has_emoticon,
    has_capslock,
    is_all_lower,
    is_bad_word_incl,
    has_url,
    has_number,
    has_mention,
    has_hashtag,
    published_at,
    row_hash,
    batch_id                as first_batch_id,
    now()                   as loaded_at
from batch b
where rn = 1
{% if is_incremental() %}
  and not exists (select 1 from {{ this }} t where t.raw_text_id = b.raw_text_id)
{% endif %}
