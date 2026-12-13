"""The window logic of the streaming job, tested on a small batch DataFrame.

Needs PySpark and Java: skipped locally if PySpark is not installed, always run in CI.
"""
import json
from datetime import datetime, timezone

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession  # noqa: E402

from spark_jobs.stream_edits_per_minute import closed_windows, edits_per_minute, parse_events  # noqa: E402


@pytest.fixture(scope="module")
def spark():
    session = (
        SparkSession.builder.master("local[1]")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    yield session
    session.stop()


def ts(hh, mm, ss):
    return int(datetime(2026, 12, 12, hh, mm, ss, tzinfo=timezone.utc).timestamp())


def kafka_rows(spark, values):
    """Shape the input like the Kafka source: one binary `value` column."""
    return spark.createDataFrame([(v.encode(),) for v in values], "value binary")


def test_events_are_counted_per_minute_split_by_bot(spark):
    events = [
        {"timestamp": ts(14, 0, 5), "type": "edit", "bot": True, "wiki": "enwiki"},
        {"timestamp": ts(14, 0, 40), "type": "edit", "bot": True, "wiki": "dewiki"},
        {"timestamp": ts(14, 0, 59), "type": "new", "bot": False, "wiki": "enwiki"},
        {"timestamp": ts(14, 1, 10), "type": "edit", "bot": False, "wiki": "enwiki"},
        {"timestamp": ts(14, 0, 30), "type": "categorize", "bot": True, "wiki": "enwiki"},  # not an edit: ignored
    ]
    raw = kafka_rows(spark, [json.dumps(e) for e in events] + ["this is not json"])  # bad message: ignored

    windows = closed_windows(edits_per_minute(parse_events(raw)))
    result = {start.strftime("%H:%M"): (edits, bots, humans) for start, _end, edits, bots, humans in windows}

    assert result == {"14:00": (3, 2, 1), "14:01": (1, 0, 1)}
    assert all(start.tzinfo == timezone.utc for start, *_ in windows)  # UTC however the machine is set
