"""Consume wiki-edits and write each event into Postgres, idempotently.

Delivery: at-least-once from Kafka + idempotent insert (ON CONFLICT DO NOTHING)
= every event stored exactly once, even if messages are read again.
Events that cannot be parsed go to the dead-letter topic wiki-edits-dlq.

Usage:
    python consumer/consumer.py                       # run until Ctrl+C
    python consumer/consumer.py --stop-when-idle 10   # exit after 10 s with no messages
"""
import argparse
import json
import os
import signal
import time
from datetime import datetime, timezone

import psycopg
from psycopg.types.json import Jsonb
from confluent_kafka import Consumer, KafkaError, KafkaException, Producer
from dotenv import load_dotenv

load_dotenv()  # reads .env in the repo root (in Docker, compose passes the variables instead)

DLQ_TOPIC = "wiki-edits-dlq"


def handle_sigterm(signum, frame):
    # `docker stop` sends SIGTERM. Turn it into the same clean shutdown as Ctrl+C,
    # so the consumer leaves the group at once instead of the group waiting ~45 s for it.
    raise KeyboardInterrupt


signal.signal(signal.SIGTERM, handle_sigterm)

parser = argparse.ArgumentParser()
parser.add_argument("--group", default="pg-writer")
parser.add_argument("--batch", type=int, default=500, help="max messages per batch")
parser.add_argument("--stop-when-idle", type=float, default=0, help="seconds with no messages before exiting (0 = never)")
args = parser.parse_args()

INSERT_SQL = """
INSERT INTO wiki_edits (event_id, event_time, wiki, title, event_type, is_bot, user_name,
                        length_old, length_new, kafka_partition, kafka_offset, raw)
VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (event_id) DO NOTHING
"""


def to_row(msg):
    """Turn one Kafka message into one table row. Raises if the event is unusable."""
    event = json.loads(msg.value())
    length = event.get("length") or {}
    return (
        event["meta"]["id"],
        datetime.fromtimestamp(event["timestamp"], tz=timezone.utc),
        event["wiki"],
        event.get("title"),
        event["type"],
        event.get("bot"),
        event.get("user"),
        length.get("old"),
        length.get("new"),
        msg.partition(),
        msg.offset(),
        Jsonb(event),
    )


BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:19092")

consumer = Consumer({
    "bootstrap.servers": BOOTSTRAP,
    "group.id": args.group,
    "auto.offset.reset": "earliest",
    "enable.auto.commit": False,   # WE decide when the position is saved: only after Postgres has the rows
})
consumer.subscribe(["wiki-edits"])

dlq = Producer({"bootstrap.servers": BOOTSTRAP, "enable.idempotence": True})


def send_to_dlq(msg, exc):
    """Park a bad message: original key and bytes untouched, the reason and origin in headers."""
    dlq.produce(
        DLQ_TOPIC,
        key=msg.key(),
        value=msg.value(),
        headers={
            "error": repr(exc)[:500],
            "source_topic": msg.topic(),
            "source_partition": str(msg.partition()),
            "source_offset": str(msg.offset()),
        },
    )

conn = psycopg.connect(
    host=os.getenv("POSTGRES_HOST", "localhost"),
    port=os.getenv("POSTGRES_PORT", "5434"),
    dbname=os.environ["POSTGRES_DB"],
    user=os.environ["POSTGRES_USER"],
    password=os.environ["POSTGRES_PASSWORD"],
)

total_read = total_new = total_bad = 0
last_message_at = time.monotonic()
try:
    while True:
        msgs = consumer.consume(num_messages=args.batch, timeout=1.0)  # up to 500 messages or 1 s

        rows = []
        real_msgs = 0  # messages with data; error events carry no offset to commit
        for msg in msgs:
            if msg.error():
                if msg.error().code() != KafkaError._PARTITION_EOF:
                    print(f"kafka error: {msg.error()}")
                continue
            real_msgs += 1
            try:
                rows.append(to_row(msg))
            except (ValueError, KeyError, TypeError) as exc:
                total_bad += 1
                send_to_dlq(msg, exc)
                print(f"bad event at p{msg.partition()} offset {msg.offset()} -> {DLQ_TOPIC}: {exc!r}")

        if real_msgs:
            last_message_at = time.monotonic()
            if rows:
                with conn.cursor() as cur:
                    cur.executemany(INSERT_SQL, rows)
                    new_rows = cur.rowcount  # rows actually inserted; conflicts count as 0
                conn.commit()                # 1) the rows are safe in Postgres
                total_new += new_rows
            else:
                new_rows = 0
            if dlq.flush(10) > 0:                    # 1b) bad events are safe in the DLQ
                raise RuntimeError("DLQ messages not delivered; not committing offsets")
            try:
                consumer.commit(asynchronous=False)  # 2) only now save the Kafka position
            except KafkaException as exc:
                if exc.args[0].code() != KafkaError._NO_OFFSET:  # "nothing new to commit" is harmless
                    raise
            total_read += real_msgs
            print(f"batch: {real_msgs} read, {new_rows} new rows (totals: {total_read} read, {total_new} new, {total_bad} bad)")
        elif args.stop_when_idle and time.monotonic() - last_message_at > args.stop_when_idle:
            print("idle, stopping")
            break
except KeyboardInterrupt:
    pass
finally:
    consumer.close()
    dlq.flush(10)
    conn.close()
    print(f"done: {total_read} read, {total_new} new rows, {total_bad} bad")
