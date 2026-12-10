{{
  config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key=['batch_id', 'source_feed', 'record_key']
  )
}}
-- Records that broke a record-level rule. They are kept out of ODS but not lost:
-- the full original record is in raw (join by batch_id + row_hash).
select
    batch_id,
    'messages'              as source_feed,
    raw_text_id::text       as record_key,
    reject_reason,
    row_hash,
    now()                   as quarantined_at
from {{ ref('stg_messages') }}
where reject_reason is not null
  and {{ batch_filter('batch_id') }}

union all

select
    batch_id,
    'labels'                as source_feed,
    label_event_id::text    as record_key,
    reject_reason,
    row_hash,
    now()                   as quarantined_at
from {{ ref('int_labels_checked') }}
where reject_reason is not null
  and {{ batch_filter('batch_id') }}
