"""Spark Structured Streaming: edits per 1-minute window (bots vs humans), live from Kafka.

    wiki-edits (Kafka) -> parse JSON -> 1-minute tumbling windows on event time
    -> 30-second watermark -> each window written once it is closed -> Postgres wiki_edits_per_minute

Run (from the repo root):
    docker compose -f docker/docker-compose.yml --profile spark up -d --build spark-stream
"""
import os
from datetime import datetime, timezone

import psycopg
from pyspark.sql import SparkSession, functions as F, types as T

KAFKA_PACKAGE = "org.apache.spark:spark-sql-kafka-0-10_2.13:4.3.0"  # must match the PySpark version
WATERMARK = "30 seconds"   # from the Day 7 lateness measurement (p99.9 = 18 s)
WINDOW = "1 minute"

# Only the fields we need; from_json ignores the rest.
EVENT_SCHEMA = T.StructType([
    T.StructField("timestamp", T.LongType()),
    T.StructField("type", T.StringType()),
    T.StructField("bot", T.BooleanType()),
    T.StructField("wiki", T.StringType()),
])

UPSERT = """
INSERT INTO wiki_edits_per_minute (window_start, window_end, edits, bot_edits, human_edits, batch_id)
VALUES (%s, %s, %s, %s, %s, %s)
ON CONFLICT (window_start) DO UPDATE SET
    window_end = EXCLUDED.window_end,
    edits = EXCLUDED.edits,
    bot_edits = EXCLUDED.bot_edits,
    human_edits = EXCLUDED.human_edits,
    batch_id = EXCLUDED.batch_id,
    updated_at = now()
"""


def parse_events(raw):
    """Kafka rows (a binary `value` column) -> one row per edit/new event with its event time."""
    return (
        raw.select(F.from_json(F.col("value").cast("string"), EVENT_SCHEMA).alias("e"))
        .select("e.*")
        .where(F.col("timestamp").isNotNull())    # unparseable messages become null; the consumer's DLQ keeps them
        .where(F.col("type").isin("edit", "new"))
        .withColumn("event_time", F.timestamp_seconds("timestamp"))   # EVENT time, not arrival time
    )


def edits_per_minute(events):
    """Tumbling 1-minute windows on event time with a watermark. Works on streaming and batch DataFrames."""
    return (
        events
        .withWatermark("event_time", WATERMARK)    # wait up to 30 s for late events
        .groupBy(F.window("event_time", WINDOW))
        .agg(
            F.count("*").alias("edits"),
            F.sum(F.when(F.col("bot"), 1).otherwise(0)).alias("bot_edits"),
            F.sum(F.when(~F.col("bot"), 1).otherwise(0)).alias("human_edits"),
        )
        .select(
            F.col("window.start").alias("window_start"),
            F.col("window.end").alias("window_end"),
            "edits", "bot_edits", "human_edits",
        )
    )


def closed_windows(df):
    """Collect windows as timezone-aware UTC datetimes.

    collect() turns Spark timestamps into NAIVE datetimes in the Python process's local time zone,
    so on a machine set to Cairo time every window would be stored 2 hours off. Going through
    epoch seconds keeps them in UTC wherever the job runs (a bug the window test caught).
    """
    utc = lambda seconds: datetime.fromtimestamp(seconds, tz=timezone.utc)  # noqa: E731
    return [
        (utc(r.ws), utc(r.we), r.edits, r.bot_edits, r.human_edits)
        for r in df.select(
            F.col("window_start").cast("long").alias("ws"),
            F.col("window_end").cast("long").alias("we"),
            "edits", "bot_edits", "human_edits",
        ).collect()
    ]


def write_batch(df, batch_id):
    """Called once per micro-batch with the windows that just closed (a few rows, so collect() is fine)."""
    rows = [window + (batch_id,) for window in closed_windows(df)]
    if not rows:
        return
    with psycopg.connect(
        host=os.environ["POSTGRES_HOST"],
        port=os.environ["POSTGRES_PORT"],
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
    ) as conn:                       # commits when the block ends
        with conn.cursor() as cur:
            cur.executemany(UPSERT, rows)
    print(f"batch {batch_id}: wrote {len(rows)} closed window(s): "
          + ", ".join(f"{r[0]:%H:%M}={r[2]}" for r in rows[:5]) + (" ..." if len(rows) > 5 else ""))


def main():
    spark = (
        SparkSession.builder.appName("wiki-edits-per-minute")
        .master("local[2]")
        .config("spark.jars.packages", KAFKA_PACKAGE)   # downloaded from Maven on the first run
        .config("spark.jars.ivy", "/ivy")               # cached in a volume, so only once
        .config("spark.sql.shuffle.partitions", "4")    # tiny data: the default 200 would be wasted work
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", os.environ["KAFKA_BOOTSTRAP"])
        .option("subscribe", "wiki-edits")
        .option("startingOffsets", "earliest")   # first run only; after that the checkpoint decides
        .option("failOnDataLoss", "false")
        .load()
    )

    query = (
        edits_per_minute(parse_events(raw)).writeStream
        .outputMode("append")             # emit each window ONCE, when the watermark closes it
        .foreachBatch(write_batch)
        .option("checkpointLocation", "/app/checkpoints/edits_per_minute")  # Kafka offsets + open window state
        .trigger(processingTime="10 seconds")
        .start()
    )
    print("streaming query started; waiting for data...")
    query.awaitTermination()


if __name__ == "__main__":
    main()
