from datetime import datetime, timezone
from types import SimpleNamespace

import pytest
import requests

from crypto_etl import producer


class FakeResponse:
    def __init__(self, status=200, body=None, json_error=False):
        self.status, self.body, self.json_error = status, body, json_error

    def raise_for_status(self):
        if self.status >= 400:
            raise requests.HTTPError(f"{self.status} error")

    def json(self):
        if self.json_error:
            raise ValueError("not json")
        return self.body


class FakeSession:
    def __init__(self, response=None, exc=None):
        self.response, self.exc, self.calls = response, exc, []

    def get(self, url, params=None, timeout=None):
        self.calls.append((url, params, timeout))
        if self.exc:
            raise self.exc
        return self.response


def test_fetch_price_returns_exact_string_and_sets_timeout():
    s = FakeSession(FakeResponse(body={"symbol": "BTCUSDT", "price": "60000.12345678"}))
    assert producer.fetch_price(session=s) == "60000.12345678"
    assert s.calls[0][2] == producer.HTTP_TIMEOUT_S  # a timeout is always passed


@pytest.mark.parametrize("response", [
    FakeResponse(status=429, body={}),
    FakeResponse(status=451, body={"msg": "restricted location"}),
    FakeResponse(json_error=True),
    FakeResponse(body={"code": -1121, "msg": "Invalid symbol."}),  # error object, 200 OK
    FakeResponse(body=["unexpected"]),
    FakeResponse(body={"symbol": "BTCUSDT", "price": "abc"}),
    FakeResponse(body={"symbol": "BTCUSDT", "price": "-5"}),
    FakeResponse(body={"symbol": "BTCUSDT", "price": "0"}),
    FakeResponse(body={"symbol": "BTCUSDT", "price": "NaN"}),
    FakeResponse(body={"symbol": "ETHUSDT", "price": "1"}),
])
def test_fetch_price_rejects_bad_responses(response):
    with pytest.raises(producer.PriceFetchError):
        producer.fetch_price(session=FakeSession(response))


def test_fetch_price_wraps_network_errors():
    with pytest.raises(producer.PriceFetchError):
        producer.fetch_price(session=FakeSession(exc=requests.ConnectTimeout("slow")))


def test_event_id_is_deterministic_across_retries():
    ld = datetime(2026, 1, 1, 12, 0, tzinfo=timezone.utc)
    a = producer.build_event("BTCUSDT", "1", ld, fetched_at=datetime(2026, 1, 1, 12, 0, 5, tzinfo=timezone.utc))
    b = producer.build_event("BTCUSDT", "1", ld, fetched_at=datetime(2026, 1, 1, 12, 1, 30, tzinfo=timezone.utc))
    assert a["event_id"] == b["event_id"] == "BTCUSDT:2026-01-01T12:00:00+00:00"
    assert a["recorded_at"] != b["recorded_at"]  # fetch time may differ; the key must not
    other = producer.build_event("BTCUSDT", "1", datetime(2026, 1, 1, 12, 1, tzinfo=timezone.utc))
    assert other["event_id"] != a["event_id"]


class FakeFuture:
    def __init__(self, exc=None):
        self.exc = exc

    def get(self, timeout=None):
        if self.exc:
            raise self.exc
        return SimpleNamespace(topic="t", partition=0, offset=7)


class FakeProducer:
    def __init__(self, fail=False, **kwargs):
        self.fail, self.kwargs, self.closed, self.sent = fail, kwargs, False, []

    def send(self, topic, key=None, value=None):
        self.sent.append((topic, key, value))
        return FakeFuture(RuntimeError("delivery failed") if self.fail else None)

    def close(self):
        self.closed = True


def test_publish_waits_for_ack_and_closes():
    made = []
    def factory(**kw):
        made.append(FakeProducer(**kw)); return made[0]
    ev = {"event_id": "x", "symbol": "S", "price": "1", "recorded_at": "t"}
    meta = producer.publish_event(ev, producer_factory=factory)
    assert meta.offset == 7 and made[0].closed
    assert made[0].kwargs["acks"] == "all"


def test_publish_failure_raises_and_still_closes():
    made = []
    def factory(**kw):
        made.append(FakeProducer(fail=True, **kw)); return made[0]
    with pytest.raises(RuntimeError):
        producer.publish_event({"event_id": "x"}, producer_factory=factory)
    assert made[0].closed
