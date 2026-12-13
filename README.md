# wiki-stream-pipeline

[![CI](https://github.com/Farid22311/wiki-stream-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/Farid22311/wiki-stream-pipeline/actions/workflows/ci.yml)

Streaming data pipeline on the live Wikimedia edit stream: a Kafka-compatible broker (Redpanda), Python producer and consumer, Spark Structured Streaming, Postgres, and a live dashboard. Companion to [nyc-taxi-pipeline](https://github.com/Farid22311/nyc-taxi-pipeline), which covers batch processing.

## Status
- [x] Day 1: Redpanda broker and console via Docker Compose (images pinned)
- [x] Days 2-3: stream preview and Kafka producer
- [x] Day 4: consumer groups and offsets (consumer/consumer_preview.py), Postgres service added
- [x] Day 5: consumer into Postgres, idempotent (`consumer/consumer.py`, table `wiki_edits`)
- [x] Day 6: dead-letter topic `wiki-edits-dlq`, consumer in a container with automatic restart
- [x] Day 7: windows and lateness measured in SQL (`sql/queries/`), watermark chosen
- [x] Day 8: Spark Structured Streaming, edits per minute with a 30 s watermark (`spark_jobs/stream_edits_per_minute.py`)
- [x] Day 9: live Grafana dashboard, producer in a container (whole pipeline starts with Docker Compose)
- [x] Day 10: pytest tests, GitHub Actions CI, v1.0 release

## Architecture

```mermaid
flowchart LR
    src["Wikimedia EventStreams<br/>(Server-Sent Events)"]
    prod["producer/producer.py<br/>container wiki-producer<br/>key = wiki:title"]
    topic[("Redpanda topic<br/>wiki-edits<br/>3 partitions")]
    cons["consumer/consumer.py<br/>container wiki-consumer<br/>group pg-writer"]
    pg[("Postgres<br/>table wiki_edits")]
    dlq[("Redpanda topic<br/>wiki-edits-dlq")]

    src -->|live events| prod
    prod -->|idempotent producer| topic
    topic --> cons
    cons -->|"insert ON CONFLICT DO NOTHING,<br/>then commit offsets"| pg
    cons -.->|unparseable events| dlq
    spark["spark_jobs/stream_edits_per_minute.py<br/>Spark Structured Streaming<br/>1-min windows, 30 s watermark"]
    agg[("Postgres<br/>table wiki_edits_per_minute")]
    topic --> spark
    spark -->|"closed windows,<br/>upsert on window_start"| agg
    graf["Grafana dashboard<br/>localhost:3000"]
    agg --> graf
    pg --> graf
```

![Live Grafana dashboard](docs/images/dashboard.png)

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
- **Idempotent writes to Postgres** (`consumer/consumer.py`, `sql/001_create_wiki_edits.sql`):
  - Primary key `event_id` = Wikimedia's `meta.id`; inserts use `ON CONFLICT (event_id) DO NOTHING`. The full event is kept in a `raw JSONB` column.
  - Auto-commit is off. Each batch (up to 500 messages) is committed to Postgres first, then its offsets to Kafka. A crash between the two causes a re-read, which the primary key absorbs; the reverse order could skip events that never reached Postgres.
  - Test: after loading all 3,638 messages, the group was rewound with `rpk group seek pg-writer --to start` and run again: 3,638 read, 0 new rows, table count still 3,638 (= 1,308 + 1,114 + 1,216 partition end offsets).
- **Dead-letter topic** (`wiki-edits-dlq`, 1 partition): an event that cannot be parsed is sent there with its original key and bytes, plus headers `error`, `source_topic`, `source_partition`, `source_offset`. The DLQ is flushed before offsets are committed. Crashing on a bad event would block the pipeline in a restart loop (poison pill); skipping it silently would lose it without a trace. Test: two empty messages produced to partition 1 (offsets 1745, 1746) landed in the DLQ with their error and origin, and the consumer kept running.
- **Consumer in Docker** (`docker/Dockerfile.consumer`, service `consumer`): inside the compose network it uses `redpanda:9092` and `postgres:5432`, because `localhost` inside a container is the container itself; `localhost:19092` and `localhost:5434` are only the ports published to the host. `restart: unless-stopped` brings it back after a crash: after stopping its process, Docker restarted it (RestartCount 1) and it resumed from its committed offsets. SIGTERM is handled like Ctrl+C, so `docker stop` leaves the consumer group cleanly.
- **Windows and lateness** (`sql/queries/q01_edits_per_minute.sql`, `q02_lateness.sql`, on 5,737 events):
  - 1-minute tumbling windows by event time: bots make 37-50% of edits. A window at the edge of a run is partial (13:10 held 1 edit because the producer started at 13:10:59), which is the same problem a streaming job has before a window is final.
  - Lateness, measured per partition in arrival (offset) order against the newest event time already seen: 41.2% of events arrive out of order, but p50 = 0 s, p99 = 7 s, p99.9 = 18 s, worst = 45 s.
  - Watermark choice: **30 seconds**. It covers p99.9 (18 s); only extreme outliers like the 45 s event would be dropped, and each window's final count is ready 30 s after the minute ends. A 0 s watermark would drop all 41% out-of-order events; 1 minute would catch everything seen but delay every result and hold more state. Events later than the watermark are dropped from the streaming count; the raw rows in Postgres still allow an exact recount later.
- **Spark Structured Streaming** (`spark_jobs/stream_edits_per_minute.py`, container `wiki-spark`, compose profile `spark`): reads `wiki-edits` directly, counts `edit`/`new` events per 1-minute tumbling window on event time (total, bots, humans) with a 30-second watermark, and writes each window once it is closed (`outputMode("append")`) through `foreachBatch`, upserting on `window_start`.
  - Check against a batch recount from the raw table (`sql/queries/q03_spark_vs_sql.sql`): all 9 windows matched exactly (`missing_in_spark = 0`), so the 30 s watermark dropped no events.
  - A window is written only when an event at least 30 s past its end has arrived, so results appear 30-40 s after each minute (plus up to the 10 s trigger). When the stream goes quiet the watermark stops moving, and the last window stays open until new data arrives.
  - The job does not use a consumer group: its Kafka offsets and the state of open windows live in the checkpoint (`spark_checkpoints` volume). Deleting it makes the job start over from the earliest offset and recompute every window; the upsert on `window_start` keeps that from creating duplicates.
- **Dashboard** (Grafana, `docker/grafana/`): the data source and the dashboard are provisioned from files at startup, so nothing is clicked together by hand and the dashboard is version-controlled. Panels: events stored, seconds since the last stored event (freshness of the consumer path), bot share and edits in the last closed minute (from Spark), edits per minute stacked bots vs humans, top 10 wikis and events by type. Refresh every 10 s. In a live run the stream carried about 1,100 edits a minute, 47% of them by bots, with commonswiki the busiest wiki and `edit` and `categorize` the main event types. Spark's bars lag 30-40 s behind the clock because each minute is written only when the watermark closes it.
- **Producer in a container** (`docker/Dockerfile.producer`, profile `live`, `restart: unless-stopped`): a dropped connection to Wikimedia ends the process and Docker restarts it. It reuses the consumer image's layers (same base and requirements).
- A 30-second run produced 1,366 messages, all delivered (partition high watermarks 537 / 446 / 383 sum to 1,366). The spread is roughly even because there are many distinct keys; the imbalance comes from hot keys, such as bots editing one page repeatedly.

## Tests
```
pip install -r requirements.txt -r requirements-dev.txt
pytest -v
```
16 tests in `tests/`, run by GitHub Actions on every push (`.github/workflows/ci.yml`, two jobs):
- **Producer** (`test_producer.py`): only `data:` lines of the event stream are parsed; canary events are detected; the key is `wiki:title`, and the same title on two wikis gives two keys.
- **Consumer** (`test_consumer.py`): an event becomes a full row with a UTC timestamp and the raw JSON kept; events without `length` get NULL lengths; empty messages, invalid JSON, a missing `meta.id` or `wiki`, and a non-numeric timestamp all raise the errors the consumer routes to the dead-letter topic.
- **Spark** (`test_spark_windows.py`): the streaming job's window logic on a small batch DataFrame: events are counted per minute and split by bot, non-edit types and unparseable messages are ignored, and windows come back in UTC. Skipped locally when PySpark is not installed; always run in CI with Java 21.

The Spark test caught a real bug: `collect()` returns naive datetimes in the machine's local time zone, so on a machine set to Cairo time every window would have been stored 2 hours off. The job now converts through epoch seconds and always writes UTC.

The scripts keep their logic in small functions (`parse_sse_line`, `make_key`, `to_row`, `parse_events`, `edits_per_minute`, `closed_windows`) and only connect to Kafka or Postgres inside `main()`, so tests import them without any running services.

## Run the whole pipeline
```
copy .env.example .env      # then set a password
docker compose -f docker/docker-compose.yml up -d
Get-Content sql\001_create_wiki_edits.sql | docker exec -i wiki-postgres psql -U wiki -d wiki
Get-Content sql\002_create_edits_per_minute.sql | docker exec -i wiki-postgres psql -U wiki -d wiki
docker exec -it redpanda rpk topic create wiki-edits --partitions 3
docker exec -it redpanda rpk topic create wiki-edits-dlq --partitions 1
docker compose -f docker/docker-compose.yml --profile spark --profile live up -d --build
```
Dashboard: http://localhost:3000 (opens without login). Stop the live stream with `docker stop wiki-producer wiki-spark`; the producer fills disk while it runs.

## Run step by step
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
Consumer as a container (Day 6 onward):
```
docker exec -it redpanda rpk topic create wiki-edits-dlq --partitions 1
docker compose -f docker/docker-compose.yml up -d --build consumer
docker logs -f wiki-consumer
docker exec -it redpanda rpk topic consume wiki-edits-dlq
```

Spark streaming job (Day 8):
```
Get-Content sql\002_create_edits_per_minute.sql | docker exec -i wiki-postgres psql -U wiki -d wiki
docker compose -f docker/docker-compose.yml --profile spark up -d --build spark-stream
docker logs -f wiki-spark
Get-Content sql\queries\q03_spark_vs_sql.sql | docker exec -i wiki-postgres psql -U wiki -d wiki
```

Analytical queries (Day 7):
```
Get-Content sql\queries\q01_edits_per_minute.sql | docker exec -i wiki-postgres psql -U wiki -d wiki
Get-Content sql\queries\q02_lateness.sql | docker exec -i wiki-postgres psql -U wiki -d wiki
```

Load into Postgres (Day 5, running the consumer on the host):
```
Get-Content sql\001_create_wiki_edits.sql | docker exec -i wiki-postgres psql -U wiki -d wiki
python consumer/consumer.py --stop-when-idle 10
docker exec -it wiki-postgres psql -U wiki -d wiki -c "SELECT count(*) FROM wiki_edits;"
```
Postgres (Day 4 onward): copy `.env.example` to `.env`, set a password, then `docker compose -f docker/docker-compose.yml up -d` starts `wiki-postgres` on port 5434.
Redpanda Console: http://localhost:8085
