-- a revoked label carries no decision; a live label always has one
select raw_text_id, is_revoked, is_toxic, toxicity_type
from {{ ref('message_labels') }}
where (is_revoked and (is_toxic is not null or toxicity_type is not null))
   or (not is_revoked and is_toxic is null and toxicity_type is null)
