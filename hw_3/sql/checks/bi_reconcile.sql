
\echo '--- from mart.agg_moderation_hourly (what Grafana queries)'
SELECT SUM(messages_cnt)                                              AS messages,
       ROUND(100.0 * SUM(toxic_cnt) / NULLIF(SUM(labeled_cnt), 0), 1)   AS toxic_share_pct,
       ROUND(100.0 * SUM(unlabeled_cnt) / NULLIF(SUM(messages_cnt), 0), 1) AS no_decision_pct
FROM mart.agg_moderation_hourly
WHERE source_platform IN ('ok.ru')
  AND hour_ts >= '2026-12-02' AND hour_ts < '2026-12-03';

\echo '--- independent: from mart.fct_message_moderation (one row per message)'
SELECT COUNT(*)                                                       AS messages,
       ROUND(100.0 * COUNT(*) FILTER (WHERE label_status = 'toxic')
             / NULLIF(COUNT(*) FILTER (WHERE label_status IN ('toxic', 'non_toxic')), 0), 1) AS toxic_share_pct,
       ROUND(100.0 * COUNT(*) FILTER (WHERE label_status NOT IN ('toxic', 'non_toxic'))
             / COUNT(*), 1)                                           AS no_decision_pct
FROM mart.fct_message_moderation
WHERE source_platform IN ('ok.ru')
  AND published_at >= '2026-12-02' AND published_at < '2026-12-03';
