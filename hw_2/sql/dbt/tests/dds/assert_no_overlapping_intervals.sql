-- versions of one message never overlap and every interval is non-empty
select a.raw_text_id, a.version_id, b.version_id as overlapping_version_id
from {{ ref('message_labels_hist') }} a
join {{ ref('message_labels_hist') }} b
  on a.raw_text_id = b.raw_text_id
 and a.version_id <> b.version_id
 and a.valid_from < b.valid_to
 and b.valid_from < a.valid_to

union all

select raw_text_id, version_id, null
from {{ ref('message_labels_hist') }}
where valid_from >= valid_to
