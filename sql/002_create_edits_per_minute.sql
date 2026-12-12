-- One row per closed 1-minute window, written by spark_jobs/stream_edits_per_minute.py.
-- window_start is the key, so a window re-emitted after a restart overwrites itself instead of duplicating.
CREATE TABLE IF NOT EXISTS wiki_edits_per_minute (
    window_start TIMESTAMPTZ PRIMARY KEY,
    window_end   TIMESTAMPTZ NOT NULL,
    edits        BIGINT NOT NULL,
    bot_edits    BIGINT NOT NULL,
    human_edits  BIGINT NOT NULL,
    batch_id     BIGINT NOT NULL,                     -- which Spark micro-batch wrote it
    updated_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
