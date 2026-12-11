# wiki-stream-pipeline

Streaming data pipeline on the live Wikimedia edit stream: a Kafka-compatible broker (Redpanda), Python producer and consumer, Spark Structured Streaming, Postgres, and a live dashboard. Companion to [nyc-taxi-pipeline](https://github.com/Farid22311/nyc-taxi-pipeline), which covers batch processing.

## Status
- [x] Day 1: Redpanda broker and console via Docker Compose (images pinned)
- [x] Days 2-3: stream preview and Kafka producer
- [x] Day 4: consumer groups and offsets (consumer/consumer_preview.py), Postgres service added
- [ ] Consumer into Postgres (idempotent upserts)
- [ ] Spark Structured Streaming aggregations
- [ ] Dashboard, tests, CI

## Architecture (so far)
```
Wikimedia EventStreams (SSE) --> producer/producer.py --> Redpanda topic wiki-edits (3 partitions) --> consumer group --> Postgres (next)
```

## Data source
[Wikimedia EventStreams](https://stream.wikimedia.org/v2/stream/recentchange) `recentchange`: every edit, page creation, categorization and log action across all Wikimedia wikis, as Server-Sent Events. No account or API key; a descriptive User-Agent header is required.

## Design decisions
- **Redpanda instead of Apache Kafka:** same Kafka protocol and client libraries, but a single light container.
- **Two listeners:** `redpanda:9092` for other containers, `localhost:19092` for scripts on the host.
- **Compose project name `wiki-stream`:** set explicitly so it does not collide with nyc-taxi-pipeline, whose compose file also sits in a `docker/` folder.
- **Message key = `wiki:title`** (for example `enwiki:Main Page`). The key decides the partition, and Kafka keeps order within a partition, so all events for one page are read in order. Title alone is not unique: the same title exists on many wikis.
- **Canary events skipped:** Wikimedia emits test events with `meta.domain = "canary"`.
- **Idempotent producer** (`enable.idempotence`) so client retries do not create duplicates; `linger.ms=50` batches sends; `flush()` on exit so buffered messages are not lost.

## Findings
- Event timestamps arrive out of order (event time differs from arrival time); this matters later for windowed aggregations and watermarks.
- **Consumer groups** (`consumer/consumer_preview.py`):
  - A group saves (commits) its position per partition in the internal topic `__consumer_offsets`; a second run of the same group resumes where the first stopped, and a new group starts at offset 0 (`auto.offset.reset=earliest`).
  - `rpk group describe` showed lag = log-end offset minus committed offset (for example 537 - 40 = 497 on partition 0); `-` means the group never read that partition.
  - With two consumers in one group, each partition went to exactly one of them; when one was stopped, the group rebalanced and the other took over its partition from the last committed offset.
  - Parallelism is capped by the partition count: a 4th consumer on a 3-partition topic sits idle as a standby.
  - Offsets are auto-committed every few seconds, so after a crash some messages are read again (at-least-once delivery). Writes to Postgres must therefore be idempotent.
- A 30-second run produced 1,366 messages, all delivered (partition high watermarks 537 / 446 / 383 sum to 1,366). The spread is roughly even because there are many distinct keys; the imbalance comes from hot keys, such as bots editing one page repeatedly.

## Run
```
docker compose -f docker/docker-compose.yml up -d
docker exec -it redpanda rpk topic create wiki-edits --partitions 3

python -m venv .venv
.venv\Scripts\activate
pip install -r requirements.txt

python producer/producer.py          # Ctrl+C to stop
docker exec -it redpanda rpk topic describe wiki-edits -p

python consumer/consumer_preview.py                 # 20 messages as group wiki-preview
python consumer/consumer_preview.py --group duo --max 0
docker exec -it redpanda rpk group describe wiki-preview
```
Postgres (Day 4 onward): copy `.env.example` to `.env`, set a password, then `docker compose -f docker/docker-compose.yml up -d` starts `wiki-postgres` on port 5434.
Redpanda Console: http://localhost:8085
