-- typed messages, one row per (batch, raw_text_id); record-level problems are flagged, not dropped
with src as (
    select
        m.*,
        row_number() over (partition by batch_id, raw_text_id order by id desc) as rn
    from {{ source('raw', 'messages') }} m
),

typed as (
    select
        batch_id,
        raw_text_id::bigint                                         as raw_text_id,
        (payload->>'dataset_id')::smallint                          as dataset_id,
        nullif(trim(payload->>'source_platform'), '')               as source_platform,
        (payload->>'is_verified')::int::boolean                     as is_verified,
        -- trim spaces and line breaks around the text:
        regexp_replace(coalesce(payload->>'text_raw', ''), '^\s+|\s+$', '', 'g') as text_raw,
        (payload->>'count_spp')::int                                as count_spp,
        (payload->>'count_rpp')::int                                as count_rpp,
        (payload->>'count_profanity')::int                          as count_profanity,
        (payload->>'has_emoji')::int::boolean                       as has_emoji,
        (payload->>'has_emoticon')::int::boolean                    as has_emoticon,
        (payload->>'has_capslock')::int::boolean                    as has_capslock,
        (payload->>'is_all_lower')::int::boolean                    as is_all_lower,
        (payload->>'is_bad_word_incl')::int::boolean                as is_bad_word_incl,
        (payload->>'has_url')::int::boolean                         as has_url,
        (payload->>'has_number')::int::boolean                      as has_number,
        (payload->>'has_mention')::int::boolean                     as has_mention,
        (payload->>'has_hashtag')::int::boolean                     as has_hashtag,
        (payload->>'published_at')::timestamp                       as published_at,
        row_hash
    from src
    where rn = 1
)

select
    *,
    length(text_raw) as text_length,
    case
        when text_raw = ''                                       then 'empty_text'
        when least(count_spp, count_rpp, count_profanity) < 0    then 'negative_counter'
    end as reject_reason
from typed
