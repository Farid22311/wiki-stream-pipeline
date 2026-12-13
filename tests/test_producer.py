import pytest

from producer.producer import is_canary, make_key, parse_sse_line


def test_parse_sse_line_returns_event_for_data_lines():
    assert parse_sse_line('data: {"wiki": "enwiki", "title": "X"}') == {"wiki": "enwiki", "title": "X"}


@pytest.mark.parametrize("line", ["", "event: message", "id: [{\"partition\":0}]", ":ok"])
def test_parse_sse_line_ignores_non_data_lines(line):
    assert parse_sse_line(line) is None


def test_canary_events_are_detected():
    assert is_canary({"meta": {"domain": "canary"}})
    assert not is_canary({"meta": {"domain": "en.wikipedia.org"}})
    assert not is_canary({})  # no meta at all must not crash


def test_key_is_wiki_and_title():
    assert make_key({"wiki": "enwiki", "title": "Main Page"}) == "enwiki:Main Page"


def test_same_title_on_two_wikis_gives_two_keys():
    # Title alone would mix two different pages under one key (and one partition)
    assert make_key({"wiki": "enwiki", "title": "Main Page"}) != make_key({"wiki": "plwiki", "title": "Main Page"})
