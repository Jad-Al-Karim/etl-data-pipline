"""Validation of messages read from Kafka."""
import json
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation


MAX_EXPONENT = 100_000


class InvalidEvent(ValueError):
    """The message can never be processed (bad JSON, missing/invalid fields)."""


@dataclass(frozen=True)
class PriceEvent:
    event_id: str
    symbol: str
    price: Decimal
    recorded_at: datetime


def _price(value):
    if isinstance(value, bool) or not isinstance(value, (str, int, float)):
        raise InvalidEvent(f"price has unsupported type {type(value).__name__}")
    try:
        price = Decimal(str(value))
    except InvalidOperation:
        raise InvalidEvent(f"price is not a number: {value!r}")
    if not price.is_finite() or price <= 0:
        raise InvalidEvent(f"price must be a positive finite number: {value!r}")
    if abs(price.adjusted()) > MAX_EXPONENT:  # PostgreSQL NUMERIC cannot hold it
        raise InvalidEvent(f"price magnitude is out of range: {value!r}")
    return price


def parse_event(raw):
    """Turn raw message bytes into a PriceEvent or raise InvalidEvent."""
    try:
        data = json.loads(raw.decode("utf-8"))
    except (UnicodeDecodeError, ValueError, AttributeError, RecursionError) as exc:
        raise InvalidEvent(f"not valid UTF-8 JSON: {exc}")
    if not isinstance(data, dict):
        raise InvalidEvent("payload is not a JSON object")

    if "event_id" in data:  # current format
        event_id, symbol = data.get("event_id"), data.get("symbol")
        price, recorded = data.get("price"), data.get("recorded_at")
        if not isinstance(recorded, str):
            raise InvalidEvent("recorded_at must be an ISO-8601 string")
        try:
            recorded_at = datetime.fromisoformat(recorded)
        except ValueError:
            raise InvalidEvent(f"recorded_at is not ISO-8601: {recorded!r}")
        if recorded_at.tzinfo is None:
            raise InvalidEvent("recorded_at must include a timezone offset")
    elif {"currency", "price_usd", "timestamp"} <= data.keys():
        # Format written by the first version of the producer (epoch-ms, no id).
        # The id must match the one migration 002 gives to existing rows.
        ts = data["timestamp"]
        if isinstance(ts, bool) or not isinstance(ts, int) or ts <= 0:
            raise InvalidEvent(f"timestamp must be a positive integer: {ts!r}")
        symbol = "BTCUSDT" if data["currency"] == "Bitcoin" else data["currency"]
        event_id, price = f"{symbol}:legacy:{ts}", data["price_usd"]
        recorded_at = datetime.fromtimestamp(ts / 1000, tz=timezone.utc)
    else:
        raise InvalidEvent(f"unrecognised message fields: {sorted(data)[:10]}")

    for name, value, limit in (("event_id", event_id, 200), ("symbol", symbol, 50)):
        if not isinstance(value, str) or not 0 < len(value) <= limit:
            raise InvalidEvent(f"{name} must be a non-empty string up to {limit} chars")
        if "\x00" in value:  # PostgreSQL text cannot contain NUL
            raise InvalidEvent(f"{name} contains a NUL character")
    return PriceEvent(event_id, symbol, _price(price), recorded_at)
