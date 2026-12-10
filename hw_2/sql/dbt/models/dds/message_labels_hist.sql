-- SCD2 history of message labels in a readable form
select
    dbt_scd_id                                          as version_id,
    raw_text_id,
    is_toxic,
    toxicity_type,
    is_revoked,
    moderator,
    label_event_id,
    dbt_valid_from                                      as valid_from,
    coalesce(dbt_valid_to, '9999-12-31'::timestamp)     as valid_to,
    (dbt_valid_to is null)                              as is_current,
    row_number() over (partition by raw_text_id order by dbt_valid_from) as version_no
from {{ ref('message_labels_scd2') }}
