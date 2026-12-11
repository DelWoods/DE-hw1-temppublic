-- key of the aggregate mart: one row per (hour_ts, source_platform)
select hour_ts, source_platform, count(*) as n
from {{ ref('agg_moderation_hourly') }}
group by 1, 2
having count(*) > 1
