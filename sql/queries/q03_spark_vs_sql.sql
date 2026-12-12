-- Does the streaming result match a batch recount from the raw table?
-- spark = what Spark Structured Streaming wrote (live, with a 30 s watermark)
-- batch = an exact recount from wiki_edits (every event, however late)
WITH batch AS (
    SELECT date_trunc('minute', event_time) AS window_start, count(*) AS edits
    FROM wiki_edits
    WHERE event_type IN ('edit', 'new')
    GROUP BY 1
)
SELECT
    s.window_start,
    s.edits            AS spark_edits,
    b.edits            AS batch_edits,
    b.edits - s.edits  AS missing_in_spark,   -- events Spark dropped as too late
    s.batch_id
FROM wiki_edits_per_minute s
LEFT JOIN batch b USING (window_start)
ORDER BY s.window_start DESC
LIMIT 20;
