-- Label of every message as it was known at the end of day as_of
with known as (
    select
        h.*,
        count(*) over (partition by h.raw_text_id) as n_versions
    from {{ source('dds', 'message_labels_hist') }} h
    where h.valid_from < {{ as_of_cutoff() }}
)

select
    raw_text_id,
    is_toxic,
    toxicity_type,
    is_revoked,
    moderator,
    valid_from      as labeled_at,
    n_versions
from known
where valid_to >= {{ as_of_cutoff() }} or is_current
