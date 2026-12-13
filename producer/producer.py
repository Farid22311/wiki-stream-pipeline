import json
import os
import signal

import requests
from confluent_kafka import Producer

URL = "https://stream.wikimedia.org/v2/stream/recentchange"
HEADERS = {"User-Agent": "wiki-stream-pipeline/0.1 (github.com/Farid22311)"}
TOPIC = "wiki-edits"


def handle_sigterm(signum, frame):
    # `docker stop` sends SIGTERM: shut down like Ctrl+C so the buffer is flushed
    raise KeyboardInterrupt


signal.signal(signal.SIGTERM, handle_sigterm)

producer = Producer({
    # localhost:19092 = the external listener (script on Windows); the container sets redpanda:9092
    "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP", "localhost:19092"),
    "enable.idempotence": True,               # broker drops duplicates if the client retries
    "linger.ms": 50,                          # wait up to 50 ms to batch messages
})

def on_delivery(err, msg):
    # Runs once per message, after the broker answers
    if err is not None:
        print(f"delivery failed: {err}")

sent = 0
try:
    with requests.get(URL, headers=HEADERS, stream=True, timeout=30) as resp:
        resp.raise_for_status()
        for line in resp.iter_lines(decode_unicode=True):
            if not line or not line.startswith("data: "):
                continue
            event = json.loads(line[len("data: "):])

            # Skip Wikimedia's test ("canary") events
            if event.get("meta", {}).get("domain") == "canary":
                continue

            # Compound key: same page on the same wiki -> same partition -> ordered
            key = f"{event.get('wiki')}:{event.get('title')}"

            producer.produce(
                TOPIC,
                key=key,
                value=json.dumps(event),
                on_delivery=on_delivery,
            )

            producer.poll(0)  # lets delivery callbacks run
            sent += 1
            if sent % 100 == 0:
                print(f"sent {sent}")
except KeyboardInterrupt:
    print("stopping...")
finally:
    producer.flush(10)  # send anything still in the buffer before exiting
    print(f"total sent: {sent}")