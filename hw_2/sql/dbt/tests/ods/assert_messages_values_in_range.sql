-- ODS must not contain what the quarantine rules reject: empty texts or negative counters
select raw_text_id, text_length, count_spp, count_rpp, count_profanity
from {{ ref('messages') }}
where text_length <= 0
   or least(count_spp, count_rpp, count_profanity) < 0
