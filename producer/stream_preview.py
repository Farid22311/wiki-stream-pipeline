import json
import requests

URL = "https://stream.wikimedia.org/v2/stream/recentchange"
HEADERS = {"User-Agent": "wiki-stream-pipeline/0.1 (github.com/Farid22311)"}  # Wikimedia blocks requests without one

with requests.get(URL, headers=HEADERS, stream=True, timeout=30) as resp:
    resp.raise_for_status()
    count = 0
    for line in resp.iter_lines(decode_unicode=True):
        # TODO 1: the stream also sends "event:", "id:" and blank lines, so keep only data lines
        if not line or not line.startswith("data: "):
            continue

        # TODO 2: cut off the "data: " prefix (6 characters) and turn the JSON text into a dict
        event = json.loads(line[len("data: "):])

        # TODO 3: .get() returns None instead of crashing if a field is missing
        print(
            event.get("timestamp"),
            event.get("wiki"),
            event.get("type"),
            event.get("bot"),
            event.get("user"),
            event.get("title"),
            sep=" | ",
        )

        # TODO 4: count events and stop at 10
        count += 1
        if count >= 10:
            break
        pass