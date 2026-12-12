-- Edits per 1-minute tumbling window (by event time), split into bots and humans.
-- Each event falls into exactly one window: the minute it happened in.
SELECT
    date_trunc('minute', event_time)          AS window_start,
    count(*)                                  AS edits,
    count(*) FILTER (WHERE is_bot)            AS bot_edits,
    count(*) FILTER (WHERE NOT is_bot)        AS human_edits,
    round(100.0 * count(*) FILTER (WHERE is_bot) / count(*), 1) AS bot_pct
FROM wiki_edits
WHERE event_type IN ('edit', 'new')           -- real content changes only
GROUP BY window_start
ORDER BY window_start DESC
LIMIT 20;
