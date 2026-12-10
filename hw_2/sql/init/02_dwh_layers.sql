-- warehouse layers (database dwh)
--   raw       : records exactly as the source API returned them, one copy per batch
--   stg       : dbt views, typed + deduplicated raw          (created by dbt)
--   ods       : current state: messages, message_labels, quarantine (created by dbt)
--   snapshots : SCD2 history of labels, dbt snapshot          (created by dbt)
--   dds       : SCD2 view with valid_from / valid_to / is_current (created by dbt)
--   meta      : load progress per batch
CREATE SCHEMA IF NOT EXISTS raw;
CREATE SCHEMA IF NOT EXISTS stg;
CREATE SCHEMA IF NOT EXISTS ods;
CREATE SCHEMA IF NOT EXISTS snapshots;
CREATE SCHEMA IF NOT EXISTS dds;
CREATE SCHEMA IF NOT EXISTS meta;

-- raw: grain = one received record; payload is kept untouched (all values as text).
-- business keys are copied into columns for convenience but NOT enforced:
-- raw must accept even broken records, checks run right after the load.
CREATE TABLE IF NOT EXISTS raw.messages (
    id            BIGSERIAL PRIMARY KEY,
    batch_id      DATE        NOT NULL,          -- source day = Airflow logical date
    raw_text_id   TEXT,                          -- business key as received
    published_at  TEXT,
    payload       JSONB       NOT NULL,
    row_hash      TEXT        NOT NULL,          -- md5 of the payload
    loaded_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_raw_messages_batch ON raw.messages (batch_id);

CREATE TABLE IF NOT EXISTS raw.labels (
    id              BIGSERIAL PRIMARY KEY,
    batch_id        DATE        NOT NULL,
    label_event_id  TEXT,                        -- event key as received
    published_at    TEXT,
    payload         JSONB       NOT NULL,
    row_hash        TEXT        NOT NULL,
    loaded_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS ix_raw_labels_batch ON raw.labels (batch_id);

-- meta: one row per processed batch = stored progress of the incremental load
CREATE TABLE IF NOT EXISTS meta.load_log (
    batch_id             DATE PRIMARY KEY,
    window_start         TIMESTAMP   NOT NULL,   -- published_at >= window_start
    window_end           TIMESTAMP   NOT NULL,   -- published_at <  window_end
    status               TEXT        NOT NULL CHECK (status IN ('running', 'success', 'failed')),
    api_messages         INTEGER,
    api_labels           INTEGER,
    raw_messages         INTEGER,
    raw_labels           INTEGER,
    quarantined          INTEGER,
    ods_messages_total   INTEGER,
    ods_labels_total     INTEGER,
    scd2_versions_total  INTEGER,
    attempts             INTEGER     NOT NULL DEFAULT 1,
    error                TEXT,
    started_at           TIMESTAMPTZ NOT NULL DEFAULT now(),
    finished_at          TIMESTAMPTZ
);
