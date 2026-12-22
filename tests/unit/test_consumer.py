import json
import threading
from types import SimpleNamespace

import psycopg2
import pytest

from app import main
from app.db import PoisonError, Store, TransientError


def rec(value, offset=0):
    if not isinstance(value, bytes):
        value = json.dumps(value).encode()
    return SimpleNamespace(topic="market_data", partition=0, offset=offset, key=None, value=value)


def good(i=0):
    return {"event_id": f"BTCUSDT:{i}", "symbol": "BTCUSDT", "price": "1.5",
            "recorded_at": "2026-01-01T00:00:00+00:00"}


class FakeStore:
    def __init__(self, script=None):
        self.rows, self.script = {}, list(script or [])

    def insert(self, event):
        if self.script:
            action = self.script.pop(0)
            if isinstance(action, Exception):
                raise action
        new = event.event_id not in self.rows
        self.rows.setdefault(event.event_id, event)
        return new


class FakeDLQ:
    def __init__(self, fail=False):
        self.sent, self.fail = [], fail

    def send(self, record, reason):
        if self.fail:
            raise TransientError("dlq down")
        self.sent.append((record.offset, reason))


def test_valid_message_stored_and_duplicate_skipped():
    store, dlq = FakeStore(), FakeDLQ()
    main.handle_record(rec(good(1)), store, dlq)
    main.handle_record(rec(good(1), offset=1), store, dlq)  # same event_id (replay)
    assert len(store.rows) == 1 and not dlq.sent


@pytest.mark.parametrize("value", [b"garbage", {"foo": 1}, {**good(), "price": "x"}])
def test_invalid_message_goes_to_dlq_not_dropped(value):
    store, dlq = FakeStore(), FakeDLQ()
    main.handle_record(rec(value), store, dlq)
    assert not store.rows and len(dlq.sent) == 1


def test_db_poison_goes_to_dlq():
    store, dlq = FakeStore([PoisonError("numeric out of range")]), FakeDLQ()
    main.handle_record(rec(good()), store, dlq)
    assert len(dlq.sent) == 1


def test_transient_db_error_propagates_so_offset_is_not_committed():
    with pytest.raises(TransientError):
        main.handle_record(rec(good()), FakeStore([TransientError("db down")]), FakeDLQ())


def test_dlq_failure_propagates_so_message_is_not_lost():
    with pytest.raises(TransientError):
        main.handle_record(rec(b"garbage"), FakeStore(), FakeDLQ(fail=True))


class FakeConsumer:
    """Serves records; supports seek like KafkaConsumer; stops after the log is drained."""
    def __init__(self, records, stop):
        self.log, self.pos, self.stop = records, 0, stop
        self.committed, self.seeks = [], []

    def poll(self, timeout_ms, max_records):
        if self.pos >= len(self.log):
            self.stop.set()
            return {}
        batch = self.log[self.pos:self.pos + max_records]
        self.pos += len(batch)
        return {("tp",): batch}

    def seek(self, tp, offset):
        self.seeks.append(offset); self.pos = offset

    def commit(self, offsets):
        self.committed.append(next(iter(offsets.values())).offset)


def test_run_retries_transient_failure_without_losing_or_duplicating(tmp_path, monkeypatch):
    monkeypatch.setattr(main, "HEARTBEAT_FILE", tmp_path / "hb")
    stop = threading.Event()
    records = [rec(good(i), offset=i) for i in range(3)]
    store = FakeStore([None, TransientError("db blip")])  # 1st ok, 2nd fails once
    consumer = FakeConsumer(records, stop)
    main.run(consumer, store, FakeDLQ(), stop, backoff_max_s=0.01)
    assert sorted(store.rows) == ["BTCUSDT:0", "BTCUSDT:1", "BTCUSDT:2"]
    assert consumer.seeks == [1]
    assert consumer.committed == [1, 2, 3]  # contiguous; offset 2 never committed before it succeeded


def test_run_continues_after_poison_message(tmp_path, monkeypatch):
    monkeypatch.setattr(main, "HEARTBEAT_FILE", tmp_path / "hb")
    stop, dlq = threading.Event(), FakeDLQ()
    records = [rec(good(0), 0), rec(b"junk", 1), rec(good(2), 2)]
    store, consumer = FakeStore(), FakeConsumer(records, stop)
    main.run(consumer, store, dlq, stop)
    assert len(store.rows) == 2 and [o for o, _ in dlq.sent] == [1]
    assert consumer.committed == [1, 2, 3]


class FakeConn:
    def __init__(self, execute_exc=None, rowcount=1):
        self.closed, self.exc, self.rowcount = 0, execute_exc, rowcount
        self.commits = self.rollbacks = 0

    def cursor(self):
        conn = self
        class Cur:
            rowcount = conn.rowcount
            def __enter__(s): return s
            def __exit__(s, *a): return False
            def execute(s, *a):
                if conn.exc: raise conn.exc
        return Cur()

    def commit(self): self.commits += 1
    def rollback(self): self.rollbacks += 1
    def close(self): self.closed = 1


def make_store(monkeypatch, conns):
    from app import db
    it = iter(conns)
    def fake_connect(dsn, retries=None, **kw):
        try:
            c = next(it)
        except StopIteration:
            raise psycopg2.OperationalError("down")
        if isinstance(c, Exception):
            raise c
        return c
    monkeypatch.setattr(db, "connect", fake_connect)
    return Store("dsn")


EVENT = SimpleNamespace(event_id="e", symbol="S", price=1, recorded_at=None)


def test_store_reconnects_after_connection_loss(monkeypatch):
    bad = FakeConn(psycopg2.OperationalError("server closed the connection"))
    ok = FakeConn()
    store = make_store(monkeypatch, [bad, ok])
    with pytest.raises(TransientError):
        store.insert(EVENT)
    assert bad.closed == 1                      # broken connection discarded
    assert store.insert(EVENT) is True and ok.commits == 1


def test_store_database_down_is_transient(monkeypatch):
    with pytest.raises(TransientError):
        make_store(monkeypatch, [psycopg2.OperationalError("refused")]).insert(EVENT)


def test_store_data_error_is_poison_and_rolled_back(monkeypatch):
    c = FakeConn(psycopg2.DataError("numeric overflow"))
    with pytest.raises(PoisonError):
        make_store(monkeypatch, [c]).insert(EVENT)
    assert c.rollbacks == 1


def test_store_conflict_reports_not_written(monkeypatch):
    assert make_store(monkeypatch, [FakeConn(rowcount=0)]).insert(EVENT) is False


def test_store_unadaptable_value_is_poison_not_a_crash(monkeypatch):
    # psycopg2 raises ValueError for e.g. NUL bytes; that used to escape and crash the consumer.
    c = FakeConn(ValueError("A string literal cannot contain NUL (0x00) characters."))
    with pytest.raises(PoisonError):
        make_store(monkeypatch, [c]).insert(EVENT)
    assert c.rollbacks == 1


def test_unexpected_parser_failure_is_dead_lettered_not_fatal(monkeypatch):
    def boom(raw):
        raise ZeroDivisionError("parser bug")
    monkeypatch.setattr(main, "parse_event", boom)
    dlq, store = FakeDLQ(), FakeStore()
    main.handle_record(rec(good()), store, dlq)
    assert len(dlq.sent) == 1 and "ZeroDivisionError" in dlq.sent[0][1] and not store.rows


def test_run_stops_promptly_and_leaves_unprocessed_offsets_uncommitted(tmp_path, monkeypatch):
    monkeypatch.setattr(main, "HEARTBEAT_FILE", tmp_path / "hb")
    stop = threading.Event()
    store = FakeStore()
    orig = store.insert
    def insert_then_stop(event):
        stop.set()                      # SIGTERM arrives while the batch is being processed
        return orig(event)
    store.insert = insert_then_stop
    consumer = FakeConsumer([rec(good(0), 0), rec(good(1), 1), rec(good(2), 2)], stop)
    main.run(consumer, store, FakeDLQ(), stop)
    assert list(store.rows) == ["BTCUSDT:0"]                  # stopped after the in-flight record
    assert consumer.committed == [1]                          # only that record's offset committed
