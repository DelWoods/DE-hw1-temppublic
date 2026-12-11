-- the current SCD2 version equals the current ODS label (history and state agree)
select o.raw_text_id
from {{ ref('message_labels') }} o
left join {{ ref('message_labels_hist') }} h
  on h.raw_text_id = o.raw_text_id and h.is_current
where h.raw_text_id is null
   or h.label_event_id <> o.label_event_id
