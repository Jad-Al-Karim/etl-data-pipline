import json
from decimal import Decimal

import pytest

from app.events import InvalidEvent, parse_event


def raw(obj):
    return json.dumps(obj).encode()


GOOD = {"event_id": "BTCUSDT:2026-01-01T00:00:00+00:00", "symbol": "BTCUSDT",
        "price": "60000.5", "recorded_at": "2026-01-01T00:00:03+00:00"}


def test_parses_current_format():
    e = parse_event(raw(GOOD))
    assert e.event_id == GOOD["event_id"] and e.price == Decimal("60000.5")
    assert e.recorded_at.utcoffset().total_seconds() == 0


def test_parses_legacy_format_with_id_matching_migration():
    e = parse_event(raw({"currency": "Bitcoin", "price_usd": 60000.5, "timestamp": 1700000000123}))
    assert e.event_id == "BTCUSDT:legacy:1700000000123"
    assert e.symbol == "BTCUSDT" and e.price == Decimal("60000.5")


@pytest.mark.parametrize("payload", [
    b"not json", b"\xff\xfe", b"[]", b"null", b"{}",
    raw({**GOOD, "price": "abc"}), raw({**GOOD, "price": "-1"}), raw({**GOOD, "price": None}),
    raw({**GOOD, "price": True}), raw({**GOOD, "price": "Infinity"}),
    raw({**GOOD, "event_id": ""}), raw({**GOOD, "event_id": 5}), raw({**GOOD, "symbol": None}),
    raw({**GOOD, "recorded_at": "yesterday"}), raw({**GOOD, "recorded_at": "2026-01-01T00:00:00"}),
    raw({**GOOD, "recorded_at": 5}),
    raw({"currency": "Bitcoin", "price_usd": 1, "timestamp": "x"}),
])
def test_rejects_invalid(payload):
    with pytest.raises(InvalidEvent):
        parse_event(payload)


# --- inputs that used to crash the consumer instead of being dead-lettered ---
import pytest as _pytest


@_pytest.mark.parametrize("raw", [
    b'{"event_id":"a\\u0000b","symbol":"X","price":"1","recorded_at":"2026-01-01T00:00:00+00:00"}',
    b'{"event_id":"a","symbol":"X\\u0000","price":"1","recorded_at":"2026-01-01T00:00:00+00:00"}',
    b"[" * 200000 + b"]" * 200000,  # RecursionError inside json.loads
    b'{"event_id":"a","symbol":"X","price":"1e999999999","recorded_at":"2026-01-01T00:00:00+00:00"}',
    b'{"event_id":"a","symbol":"X","price":"1e-999999999","recorded_at":"2026-01-01T00:00:00+00:00"}',
], ids=["nul-in-event_id", "nul-in-symbol", "deeply-nested-json", "huge-exponent", "tiny-exponent"])
def test_inputs_that_could_crash_the_consumer_are_rejected_cleanly(raw):
    with _pytest.raises(InvalidEvent):
        parse_event(raw)
