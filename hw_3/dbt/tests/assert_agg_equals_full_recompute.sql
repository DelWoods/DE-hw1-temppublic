-- the (possibly incrementally refreshed) 
-- aggregate must equal a full recomputation from the detail mart:
-- no row of one side may be missing in the other
with full_recompute as (
    select
        hour_ts,
        source_platform,
        count(*)                                                        as messages_cnt,
        count(*) filter (where label_status in ('toxic', 'non_toxic'))  as labeled_cnt,
        count(*) filter (where label_status = 'toxic')                  as toxic_cnt,
        count(*) filter (where label_status = 'revoked')                as revoked_cnt,
        count(*) filter (where n_versions > 1)                          as relabeled_cnt,
        sum(count_profanity)                                            as profanity_sum
    from {{ ref('fct_message_moderation') }}
    group by 1, 2
),

mart as (
    select hour_ts, source_platform, messages_cnt, labeled_cnt, toxic_cnt,
           revoked_cnt, relabeled_cnt, profanity_sum
    from {{ ref('agg_moderation_hourly') }}
)

(select 'missing_in_mart' as side, * from full_recompute except select 'missing_in_mart', * from mart)
union all
(select 'extra_in_mart' as side, * from mart except select 'extra_in_mart', * from full_recompute)
