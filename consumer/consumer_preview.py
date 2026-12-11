"""Day 4: read wiki-edits back and see consumer groups and offsets in action.

Usage:
    python consumer/consumer_preview.py                 # group wiki-preview, 20 messages
    python consumer/consumer_preview.py --group other   # a different group
    python consumer/consumer_preview.py --max 0         # run until Ctrl+C
"""
import argparse
import json

from confluent_kafka import Consumer, KafkaError

parser = argparse.ArgumentParser()
parser.add_argument("--group", default="wiki-preview")
parser.add_argument("--max", type=int, default=20, help="stop after N messages (0 = never)")
args = parser.parse_args()

consumer = Consumer({
    "bootstrap.servers": "localhost:19092",
    "group.id": args.group,            # consumers with the same group.id share the work
    "auto.offset.reset": "earliest",   # a NEW group with no saved position starts at offset 0
    "enable.auto.commit": True,        # save our position in the background (every 5 s by default)
})
consumer.subscribe(["wiki-edits"])

read = 0
try:
    while args.max == 0 or read < args.max:
        msg = consumer.poll(1.0)       # wait up to 1 s for a message
        if msg is None:
            continue                   # nothing yet (or the group is still being set up)
        if msg.error():
            if msg.error().code() != KafkaError._PARTITION_EOF:
                print(f"error: {msg.error()}")
            continue

        event = json.loads(msg.value())
        print(f"p{msg.partition()} offset {msg.offset():>5} | {msg.key().decode()[:60]} | {event.get('type')}")
        read += 1
except KeyboardInterrupt:
    pass
finally:
    consumer.close()                   # commits the final position and leaves the group cleanly
    print(f"read {read} messages as group '{args.group}'")
