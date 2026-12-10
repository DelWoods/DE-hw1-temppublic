-- label events of the processed batch(es) with the reason to reject them (null = valid).
-- shared by ods.message_labels (valid ones) and ods.quarantine (rejected ones)
select
    l.*,
    case
        when l.op not in ('SET', 'REVOKE')                               then 'unknown_op'
        when l.op = 'SET' and l.is_toxic not in (0, 1)                   then 'is_toxic_out_of_range'
        when l.op = 'SET' and l.is_toxic is null and l.toxicity_type is null then 'empty_label'
        when m.raw_text_id is null                                       then 'orphan_label'
    end as reject_reason
from {{ ref('stg_labels') }} l
left join {{ ref('messages') }} m
    on m.raw_text_id = l.raw_text_id
