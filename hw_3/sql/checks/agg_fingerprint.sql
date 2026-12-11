-- content fingerprint of the aggregate mart (business columns only, technical columns excluded):
-- equal fingerprints before/after a replay or a --full-refresh = identical result
SELECT COUNT(*)                                   AS rows,
       SUM(messages_cnt)                          AS messages,
       SUM(toxic_cnt)                             AS toxic,
       md5(string_agg(concat_ws('|', hour_ts, source_platform, messages_cnt, labeled_cnt, toxic_cnt,
                                unlabeled_cnt, revoked_cnt, relabeled_cnt, verified_cnt,
                                profanity_sum, text_length_sum),
                      ';' ORDER BY hour_ts, source_platform)) AS fingerprint
FROM mart.agg_moderation_hourly;
