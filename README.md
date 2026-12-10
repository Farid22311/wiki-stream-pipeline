# wiki-stream-pipeline

Streaming data pipeline on the live Wikimedia edit stream: a Kafka-compatible broker (Redpanda), Python producer and consumer, Spark Structured Streaming, Postgres, and a live dashboard. Companion to [nyc-taxi-pipeline](https://github.com/Farid22311/nyc-taxi-pipeline), which covers batch processing.

## Status
- [x] Day 1: Redpanda broker and console via Docker Compose

## Run
```
docker compose -f docker/docker-compose.yml up -d
```
Redpanda Console: http://localhost:8085
