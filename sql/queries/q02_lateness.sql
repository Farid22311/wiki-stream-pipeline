-- How out of order do events arrive? This is the number a watermark is chosen from.
--
-- Within each Kafka partition, offsets give the arrival order. For every event we take the
-- latest event_time seen BEFORE it in that partition. If the event is older than that, it
-- arrived late, and "seconds_behind" says by how much.
WITH ordered AS (
    SELECT
        kafka_partition,
        kafka_offset,
        event_time,
        max(event_time) OVER (
            PARTITION BY kafka_partition
            ORDER BY kafka_offset
            ROWS BETWEEN UNBOUNDED PRECEDING AND 1 PRECEDING
        ) AS max_seen_before
    FROM wiki_edits
),
behind AS (
    SELECT GREATEST(EXTRACT(EPOCH FROM max_seen_before - event_time), 0) AS seconds_behind
    FROM ordered
    WHERE max_seen_before IS NOT NULL          -- the first event of each partition has nothing before it
)
SELECT
    count(*)                                                        AS events,
    count(*) FILTER (WHERE seconds_behind > 0)                      AS out_of_order,
    round(100.0 * count(*) FILTER (WHERE seconds_behind > 0) / count(*), 1) AS pct_out_of_order,
    percentile_cont(0.50) WITHIN GROUP (ORDER BY seconds_behind)    AS p50_seconds,
    percentile_cont(0.99) WITHIN GROUP (ORDER BY seconds_behind)    AS p99_seconds,
    percentile_cont(0.999) WITHIN GROUP (ORDER BY seconds_behind)   AS p999_seconds,
    max(seconds_behind)                                             AS worst_seconds
FROM behind;
