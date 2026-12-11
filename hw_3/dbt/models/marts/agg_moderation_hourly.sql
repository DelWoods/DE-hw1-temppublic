{#
  Aggregate mart for the dashboard.
    grain   : one row per hour of publication x source_platform
    key     : (hour_ts, source_platform)
    measures: additive counters only; shares are computed in BI as sum(numerator) / sum(denominator)
  Incremental refresh (delete+insert by the key):
    prev_as_of = as_of of the latest build (last row of meta.mart_build_log).
    Affected groups = (hour, platform) that got
      * new messages      : first_batch_id > prev_as_of
      * a changed label   : the label version current at as_of appeared after prev_as_of
                            (first label, relabel or revoke of an old message -> its old hour is touched)
    Only these groups are recomputed in full from fct; all other rows stay as they are.
    Replay with the same as_of -> no affected groups -> nothing changes.
    Moving as_of backwards is refused: use --full-refresh.
#}
{{
  config(
    materialized='incremental',
    incremental_strategy='delete+insert',
    unique_key=['hour_ts', 'source_platform'],
    indexes=[{'columns': ['source_platform', 'hour_ts'], 'unique': True}],
    post_hook="
      insert into meta.mart_build_log
        (as_of, mode, groups_rebuilt, groups_total, messages_total, toxic_total, dbt_invocation_id)
      select
        " ~ as_of_date() ~ ",
        case when " ~ (flags.FULL_REFRESH | string) ~ " then 'full_refresh'
             when not exists (select 1 from meta.mart_build_log) then 'initial'
             else 'incremental' end,
        count(*) filter (where dbt_invocation_id = '" ~ invocation_id ~ "'),
        count(*),
        coalesce(sum(messages_cnt), 0),
        coalesce(sum(toxic_cnt), 0),
        '" ~ invocation_id ~ "'
      from {{ this }}"
  )
}}

{% set prev_as_of = none %}
{% if is_incremental() %}
    {% set prev_as_of = prev_as_of_guarded() %}
{% endif %}

with fct as (
    select * from {{ ref('fct_message_moderation') }}
)

{% if prev_as_of is not none %}
, affected as (
    select hour_ts, source_platform
    from fct
    where first_batch_id > '{{ prev_as_of }}'::date                     -- new messages
       or labeled_at    >= ('{{ prev_as_of }}'::date + 1)::timestamp   -- label changed after the last build
    group by 1, 2
)
{% endif %}

select
    f.hour_ts,
    f.source_platform,
    count(*)                                                        as messages_cnt,
    count(*) filter (where label_status in ('toxic', 'non_toxic'))  as labeled_cnt,
    count(*) filter (where label_status = 'toxic')                  as toxic_cnt,
    count(*) filter (where label_status not in ('toxic', 'non_toxic')) as unlabeled_cnt,
    count(*) filter (where label_status = 'revoked')                as revoked_cnt,
    count(*) filter (where n_versions > 1)                          as relabeled_cnt,
    count(*) filter (where is_verified)                             as verified_cnt,
    sum(count_profanity)                                            as profanity_sum,
    sum(text_length)                                                as text_length_sum,
    {{ as_of_date() }}                                              as as_of,
    '{{ invocation_id }}'::text                                     as dbt_invocation_id,
    now()                                                           as refreshed_at
from fct f
{% if prev_as_of is not none %}
where (f.hour_ts, f.source_platform) in (select hour_ts, source_platform from affected)
{% endif %}
group by 1, 2
