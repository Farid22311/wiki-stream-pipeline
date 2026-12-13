import json
from datetime import datetime, timezone

import pytest

from consumer.consumer import BAD_EVENT_ERRORS, to_row

EDIT = {
    "meta": {"id": "6f1c7a52-0000-4000-8000-000000000001", "domain": "en.wikipedia.org"},
    "timestamp": 1796939161,
    "wiki": "enwiki",
    "title": "Glasgow",
    "type": "edit",
    "bot": False,
    "user": "Someone",
    "length": {"old": 1000, "new": 1042},
}


def encode(event):
    return json.dumps(event).encode()


def test_edit_becomes_a_full_row():
    row = to_row(encode(EDIT), partition=2, offset=17)
    event_id, event_time, wiki, title, event_type, is_bot, user, old, new, partition, offset, raw = row
    assert event_id == EDIT["meta"]["id"]
    assert event_time == datetime.fromtimestamp(1796939161, tz=timezone.utc)
    assert event_time.tzinfo is not None  # stored as TIMESTAMPTZ, never naive
    assert (wiki, title, event_type, is_bot, user) == ("enwiki", "Glasgow", "edit", False, "Someone")
    assert (old, new) == (1000, 1042)
    assert (partition, offset) == (2, 17)
    assert raw.obj == EDIT  # the full event is kept


def test_event_without_length_gets_null_lengths():
    categorize = {k: v for k, v in EDIT.items() if k != "length"} | {"type": "categorize"}
    row = to_row(encode(categorize), 0, 0)
    assert row[7] is None and row[8] is None


@pytest.mark.parametrize(
    "value, reason",
    [
        (b"", "empty message (what reached the DLQ on Day 6)"),
        (b"this is not json", "not JSON"),
        (encode({"meta": {}}), "missing meta.id"),
        (encode({k: v for k, v in EDIT.items() if k != "wiki"}), "missing wiki"),
        (encode(EDIT | {"timestamp": "yesterday"}), "timestamp is not a number"),
    ],
)
def test_bad_events_raise_an_error_the_consumer_sends_to_the_dlq(value, reason):
    with pytest.raises(BAD_EVENT_ERRORS):
        to_row(value, 0, 0)
