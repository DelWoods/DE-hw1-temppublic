-- BEFORE: the dashboard KPI "toxic share" computed straight from the input ODS + DDS 
-- i.e. what every dashboard refresh would have to do without the mart.

-- Filters = dashboard filters: platform ok.ru
EXPLAIN (ANALYZE, BUFFERS, COSTS OFF)
SELECT ROUND(100.0 * COUNT(*) FILTER (WHERE h.is_toxic = 1)
             / NULLIF(COUNT(*) FILTER (WHERE h.is_toxic IS NOT NULL), 0), 1) AS toxic_share_pct
FROM ods.messages m
JOIN dds.message_labels_hist h
  ON h.raw_text_id = m.raw_text_id
 AND h.is_current
 AND NOT h.is_revoked
WHERE m.source_platform IN ('ok.ru')
  AND m.published_at >= '2026-12-02' AND m.published_at < '2026-12-03';
