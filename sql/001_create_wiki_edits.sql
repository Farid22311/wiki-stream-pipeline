-- One row per Wikimedia recentchange event.
-- event_id (meta.id) is unique per event, so it is the primary key:
-- a re-read message hits ON CONFLICT and is skipped instead of duplicated.
CREATE TABLE IF NOT EXISTS wiki_edits (
    event_id        UUID PRIMARY KEY,           -- meta.id
    event_time      TIMESTAMPTZ NOT NULL,       -- when the change happened (event time)
    wiki            TEXT NOT NULL,              -- enwiki, wikidatawiki, ...
    title           TEXT,                       -- page title
    event_type      TEXT NOT NULL,              -- edit, new, categorize, log
    is_bot          BOOLEAN,
    user_name       TEXT,
    length_old      INTEGER,                    -- page size before (edits only)
    length_new      INTEGER,                    -- page size after (edits and new pages)
    kafka_partition INTEGER NOT NULL,           -- where the row came from, for debugging
    kafka_offset    BIGINT  NOT NULL,
    ingested_at     TIMESTAMPTZ NOT NULL DEFAULT now(),  -- when we wrote it (arrival side)
    raw             JSONB NOT NULL              -- the full event, so nothing is lost
);
