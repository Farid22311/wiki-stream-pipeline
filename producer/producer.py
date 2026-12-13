"""Read the live Wikimedia recentchange stream and send every event to the Kafka topic wiki-edits.

Key = wiki:title, so all events for one page land in one partition and stay in order.
"""
import json
import os
import signal

import requests
from confluent_kafka import Producer

URL = "https://stream.wikimedia.org/v2/stream/recentchange"
HEADERS = {"User-Agent": "wiki-stream-pipeline/0.1 (github.com/Farid22311)"}
TOPIC = "wiki-edits"
DATA_PREFIX = "data: "


def parse_sse_line(line):
    """Return the event dict from one Server-Sent Events line, or None for non-data lines."""
    if not line or not line.startswith(DATA_PREFIX):
        return None  # blank lines, "event:", "id:" and ":ok" comments carry no event
    return json.loads(line[len(DATA_PREFIX):])


def is_canary(event):
    """Wikimedia sends test events with meta.domain == "canary"; they are not real edits."""
    return (event.get("meta") or {}).get("domain") == "canary"


def make_key(event):
    """Compound key: the same title exists on many wikis, so wiki + title identifies one page."""
    return f"{event.get('wiki')}:{event.get('title')}"


def handle_sigterm(signum, frame):
    # `docker stop` sends SIGTERM: shut down like Ctrl+C so the buffer is flushed
    raise KeyboardInterrupt


def on_delivery(err, msg):
    # Runs once per message, after the broker answers
    if err is not None:
        print(f"delivery failed: {err}")


def main():
    signal.signal(signal.SIGTERM, handle_sigterm)
    producer = Producer({
        # localhost:19092 = the external listener (script on Windows); the container sets redpanda:9092
        "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP", "localhost:19092"),
        "enable.idempotence": True,   # broker drops duplicates if the client retries
        "linger.ms": 50,              # wait up to 50 ms to batch messages
    })

    sent = 0
    try:
        with requests.get(URL, headers=HEADERS, stream=True, timeout=30) as resp:
            resp.raise_for_status()
            for line in resp.iter_lines(decode_unicode=True):
                event = parse_sse_line(line)
                if event is None or is_canary(event):
                    continue
                producer.produce(TOPIC, key=make_key(event), value=json.dumps(event), on_delivery=on_delivery)
                producer.poll(0)  # lets delivery callbacks run
                sent += 1
                if sent % 100 == 0:
                    print(f"sent {sent}")
    except KeyboardInterrupt:
        print("stopping...")
    finally:
        producer.flush(10)  # send anything still in the buffer before exiting
        print(f"total sent: {sent}")


if __name__ == "__main__":
    main()
