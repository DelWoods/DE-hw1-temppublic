\echo '--- mart.agg_moderation_hourly: rows / distinct keys / totals'
SELECT COUNT(*) AS rows, COUNT(DISTINCT (hour_ts, source_platform)) AS distinct_keys,
       SUM(messages_cnt) AS messages, SUM(labeled_cnt) AS labeled, SUM(toxic_cnt) AS toxic,
       MAX(as_of) AS as_of
FROM mart.agg_moderation_hourly;

\echo '--- sample rows (key = hour_ts, source_platform)'
SELECT hour_ts, source_platform, messages_cnt, labeled_cnt, toxic_cnt, unlabeled_cnt,
       revoked_cnt, relabeled_cnt, as_of
FROM mart.agg_moderation_hourly
ORDER BY hour_ts, source_platform
LIMIT 8;

\echo '--- mart.fct_message_moderation: rows / distinct keys / statuses'
SELECT COUNT(*) AS rows, COUNT(DISTINCT raw_text_id) AS distinct_keys,
       COUNT(*) FILTER (WHERE label_status = 'toxic')     AS toxic,
       COUNT(*) FILTER (WHERE label_status = 'non_toxic') AS non_toxic,
       COUNT(*) FILTER (WHERE label_status = 'undecided') AS undecided,
       COUNT(*) FILTER (WHERE label_status = 'revoked')   AS revoked
FROM mart.fct_message_moderation;

\echo '--- meta.mart_build_log'
SELECT id, as_of, mode, groups_rebuilt, groups_total, messages_total, toxic_total, built_at
FROM meta.mart_build_log
ORDER BY id;
