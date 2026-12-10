{#
  SCD2 history of the moderation label of a message.
    business key : raw_text_id
    version time : labeled_at (business time of the moderator decision) -> dbt_valid_from / dbt_valid_to
    new version  : only when labeled_at of the ODS row moved forward (relabel or revoke);
                   a replay or an ignored late event leaves labeled_at unchanged -> no new version
    deletes      : the source never deletes; a withdrawn label is a REVOKE event = a new version
                   with is_revoked = true, so hard-delete handling is not needed
#}
{% snapshot message_labels_scd2 %}
{{
  config(
    target_schema='snapshots',
    unique_key='raw_text_id',
    strategy='timestamp',
    updated_at='labeled_at'
  )
}}
select
    raw_text_id,
    is_toxic,
    toxicity_type,
    is_revoked,
    moderator,
    labeled_at,
    label_event_id
from {{ ref('message_labels') }}
{% endsnapshot %}
