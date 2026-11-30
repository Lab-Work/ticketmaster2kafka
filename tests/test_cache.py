"""The Valkey event cache: what is written, what is pruned, and that it can never hurt the feed.

A FakeCache stands in for lv_cache_connector (the same three calls the service makes), so nothing
here needs Valkey.
"""

from __future__ import annotations

import datetime as dt
import json
import logging

import pytest

import ticketmaster2kafka as t
from conftest import FakeRequests, FakeResponse, make_event, page_doc

KEY = t.EVENT_CACHE_KEY
NOW = dt.datetime(2026, 11, 30, 12, 0, 0, tzinfo=dt.timezone.utc)


class FakeCache:
    def __init__(self):
        self.hashes: dict[str, dict] = {}
        self.calls: list[tuple] = []
        self.fail: dict[str, Exception] = {}       # op -> exception to raise

    def _go(self, op, *args):
        self.calls.append((op, *args))
        if op in self.fail:
            raise self.fail[op]

    def hash_set(self, key, fields, *, ttl_s=None, raw=None):
        self._go("hash_set", key, ttl_s)
        self.hashes.setdefault(key, {}).update(json.loads(json.dumps(fields)))

    def hash_get_all(self, key, *, raw=None):
        self._go("hash_get_all", key)
        return dict(self.hashes.get(key, {}))

    def hash_delete(self, key, *fields):
        self._go("hash_delete", key, fields)
        return sum(self.hashes.get(key, {}).pop(f, None) is not None for f in fields)


@pytest.fixture
def cache():
    return FakeCache()


@pytest.fixture
def tm(make_producer, cache, monkeypatch):
    monkeypatch.setattr(t, "datetime", type("D", (dt.datetime,), {"now": classmethod(lambda cls, tz=None: NOW)}))
    producer = make_producer()
    producer.cache = cache
    return producer


def ev(eid, hours_from_now, name=None):
    start = (NOW + dt.timedelta(hours=hours_from_now)).strftime("%Y-%m-%dT%H:%M:%SZ")
    return make_event(eid, name=name or f"Show {eid}", start=start)


def test_every_event_is_written_as_its_flattened_listing(tm, cache, tel):
    tm.write_event_cache([ev("a", 5), ev("b", 50)], fetched=2)
    stored = cache.hashes[KEY]
    assert set(stored) == {"a", "b"}
    a = stored["a"]
    assert a["name"] == "Show a" and a["venue_name"] == "Bridgestone Arena"
    assert a["venue_lat"] == 36.159 and a["venue_lon"] == -86.778          # numbers, not strings
    assert a["class_segment"] == "Music" and a["status_code"] == "onsale"
    assert a["fetched_at"] == NOW.isoformat()
    assert cache.calls[0] == ("hash_set", KEY, t.EVENT_CACHE_TTL_S)
    assert tel.value("cache_ops_total", op="hash_set", outcome="ok") == 1


def test_an_event_that_started_within_the_window_is_kept_though_the_api_no_longer_lists_it(tm, cache):
    tm.write_event_cache([ev("running", 5), ev("later", 30)], fetched=2)
    cache.hashes[KEY]["running"]["start_datetime_utc"] = (NOW - dt.timedelta(hours=3)).isoformat()
    tm.write_event_cache([ev("later", 30)], fetched=1)
    assert set(cache.hashes[KEY]) == {"running", "later"}


def test_an_event_that_started_long_ago_is_deleted(tm, cache):
    tm.write_event_cache([ev("old", 5), ev("later", 30)], fetched=2)
    cache.hashes[KEY]["old"]["start_datetime_utc"] = (NOW - dt.timedelta(hours=t.CACHE_KEEP_PAST_H + 1)).isoformat()
    tm.write_event_cache([ev("later", 30)], fetched=1)
    assert set(cache.hashes[KEY]) == {"later"}


def test_an_upcoming_event_the_api_dropped_is_deleted(tm, cache):
    tm.write_event_cache([ev("a", 5), ev("b", 30)], fetched=2)
    tm.write_event_cache([ev("b", 30)], fetched=1)
    assert set(cache.hashes[KEY]) == {"b"}
    assert ("hash_delete", KEY, ("a",)) in cache.calls


def test_a_cut_short_poll_deletes_nothing_that_has_not_started(tm, cache):
    tm.write_event_cache([ev("a", 5), ev("b", 30)], fetched=2)
    tm.write_event_cache([ev("b", 30)], fetched=t.MAX_EVENTS_PER_POLL)
    assert set(cache.hashes[KEY]) == {"a", "b"}


def test_a_record_with_no_usable_start_is_deleted_when_not_in_the_poll(tm, cache):
    cache.hashes[KEY] = {"junk": {"name": "x", "start_datetime_utc": "not a date"}, "none": {"name": "y"}}
    tm.write_event_cache([ev("a", 5)], fetched=1)
    assert set(cache.hashes[KEY]) == {"a"}


def test_an_empty_poll_touches_nothing(tm, cache):
    tm.write_event_cache([], fetched=0)
    assert cache.calls == []


def test_a_blank_cache_is_off(make_producer):
    producer = make_producer()
    assert producer.cache is None
    producer.write_event_cache([ev("a", 5)], fetched=1)      # no error, nothing to write to


def test_a_connection_failure_skips_the_rest_of_the_poll(tm, cache, tel, caplog):
    caplog.set_level(logging.WARNING)
    cache.fail["hash_set"] = t.LvCacheConnectionError("refused")
    tm.write_event_cache([ev("a", 5)], fetched=1)
    assert [c[0] for c in cache.calls] == ["hash_set"]                   # one attempt, then stop
    assert tel.value("cache_ops_total", op="hash_set", outcome="failed") == 1
    assert [r.getMessage() for r in caplog.records] == ["cache_op_failed"]
    cache.fail["hash_set"] = t.LvCacheConnectionError("refused")
    cache.fail.pop("hash_set")
    cache.fail["hash_get_all"] = t.LvCacheConnectionError("refused")
    tm.write_event_cache([ev("a", 5)], fetched=1)
    assert tel.value("cache_ops_total", op="hash_delete", outcome="skipped") == 0   # nothing to delete: no call


def test_a_failed_write_that_is_not_a_connection_error_does_not_skip_the_rest(tm, cache, tel):
    cache.fail["hash_set"] = RuntimeError("OOM command not allowed")
    tm.write_event_cache([ev("a", 5)], fetched=1)
    assert [c[0] for c in cache.calls] == ["hash_set"]          # nothing was written, so nothing to prune
    cache.fail.clear()
    cache.hashes[KEY] = {"gone": {"start_datetime_utc": (NOW + dt.timedelta(hours=9)).isoformat()}}
    cache.fail["hash_get_all"] = RuntimeError("boom")
    tm.write_event_cache([ev("a", 5)], fetched=1)
    assert tel.value("cache_ops_total", op="hash_get_all", outcome="failed") == 1


def test_an_event_with_no_id_or_a_bad_coordinate_is_skipped_not_fatal(tm, cache):
    no_id = ev("x", 5)
    del no_id["id"]
    bad_coord = ev("bad", 5)
    bad_coord["_embedded"]["venues"][0]["location"]["latitude"] = "north"
    tm.write_event_cache([no_id, bad_coord, ev("good", 5)], fetched=3)
    assert set(cache.hashes[KEY]) == {"good"}


def test_the_poll_loop_writes_the_cache_after_kafka_and_the_database_and_without_junk(monkeypatch, tel, kafka, db, cache):
    events = [ev("show", 5, "The Show"), ev("dinner", 5, "The Show BetMGM Dinner Reservation"),
              ev("copy", 5, "The Show")]
    monkeypatch.setattr(t.requests, "get", FakeRequests([FakeResponse(200, page_doc(events))]))
    monkeypatch.setattr(t.TicketmasterEventsProducer, "wait",
                        lambda self: monkeypatch.setattr(t, "_shutdown", True))
    t.update_ticketmaster_events("https://app.ticketmaster.com", 60, kafka, db, tel,
                                 dict(t.DEFAULT_QUERY_PARAMS), cache)
    assert set(cache.hashes[KEY]) == {"copy"}
    assert [r["id"] for r in db.stored] == ["copy"] and len(kafka.produced) == 1


def test_a_cache_that_raises_cannot_cost_the_cycle(monkeypatch, tel, kafka, db, cache):
    cache.fail["hash_set"] = Exception("anything at all")
    monkeypatch.setattr(t.requests, "get", FakeRequests([FakeResponse(200, page_doc([ev("a", 5)]))]))
    monkeypatch.setattr(t.TicketmasterEventsProducer, "wait",
                        lambda self: monkeypatch.setattr(t, "_shutdown", True))
    t.update_ticketmaster_events("https://app.ticketmaster.com", 60, kafka, db, tel,
                                 dict(t.DEFAULT_QUERY_PARAMS), cache)
    assert len(kafka.produced) == 1 and [r["id"] for r in db.stored] == ["a"]
