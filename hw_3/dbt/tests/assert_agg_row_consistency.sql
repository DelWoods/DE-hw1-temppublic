-- every message is either labeled or not; toxic is a part of labeled; 
-- revoked is a part of unlabeled
select *
from {{ ref('agg_moderation_hourly') }}
where labeled_cnt + unlabeled_cnt <> messages_cnt
   or toxic_cnt   > labeled_cnt
   or revoked_cnt > unlabeled_cnt
   or relabeled_cnt > messages_cnt
   or messages_cnt <= 0
