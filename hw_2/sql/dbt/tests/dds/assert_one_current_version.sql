-- at most one current version per message
select raw_text_id, count(*) as current_versions
from {{ ref('message_labels_hist') }}
where is_current
group by raw_text_id
having count(*) > 1
