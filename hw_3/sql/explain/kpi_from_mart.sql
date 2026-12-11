-- AFTER: the same KPI with the same filters from the aggregate mart
-- (pre-aggregated by hour x platform, 
-- index (source_platform, hour_ts)) - the query used by the dashboard.
EXPLAIN (ANALYZE, BUFFERS, COSTS OFF)
SELECT ROUND(100.0 * SUM(toxic_cnt) / NULLIF(SUM(labeled_cnt), 0), 1) AS toxic_share_pct
FROM mart.agg_moderation_hourly
WHERE source_platform IN ('ok.ru')
  AND hour_ts >= '2026-12-02' AND hour_ts < '2026-12-03';
