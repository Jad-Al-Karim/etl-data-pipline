"""Fetch a price from the Binance public API and publish it to Kafka.

Kept free of Airflow imports so it can be unit-tested without Airflow.
"""
import json
import logging
import os
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation

import requests
from kafka import KafkaProducer

log = logging.getLogger(__name__)

SYMBOL = os.environ.get("PRICE_SYMBOL", "BTCUSDT")
API_URL = os.environ.get(
    "PRICE_API_URL", "https://api.binance.com/api/v3/ticker/price"
)
TOPIC = os.environ.get("KAFKA_TOPIC", "market_data")
BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "broker:19092")
HTTP_TIMEOUT_S = float(os.environ.get("PRICE_API_TIMEOUT_S", "10"))
SEND_TIMEOUT_S = float(os.environ.get("KAFKA_SEND_TIMEOUT_S", "15"))


class PriceFetchError(RuntimeError):
    """The price API answered with an error or an unusable body."""


def fetch_price(symbol=SYMBOL, url=API_URL, timeout=HTTP_TIMEOUT_S, session=requests):
    """Return the latest price for *symbol* as a string exactly as the API sent it.

    The string is kept (not float-converted) so no precision is lost; the
    consumer stores it in a NUMERIC column.
    """
    try:
        response = session.get(url, params={"symbol": symbol}, timeout=timeout)
        response.raise_for_status()
        body = response.json()
    except requests.RequestException as exc:
        raise PriceFetchError(f"price API request failed: {exc}") from exc
    except ValueError as exc:  # invalid JSON
        raise PriceFetchError(f"price API returned invalid JSON: {exc}") from exc

    if not isinstance(body, dict) or "price" not in body:
        raise PriceFetchError(f"price API response has no 'price' field: {str(body)[:200]}")
    if body.get("symbol") not in (None, symbol):
        raise PriceFetchError(f"price API returned symbol {body.get('symbol')!r}, wanted {symbol!r}")

    price = str(body["price"])
    try:
        value = Decimal(price)
    except InvalidOperation as exc:
        raise PriceFetchError(f"price is not a number: {price!r}") from exc
    if not value.is_finite() or value <= 0:
        raise PriceFetchError(f"price is not a positive finite number: {price!r}")
    return price


def build_event(symbol, price, logical_date, fetched_at=None):
    """Build the Kafka payload.

    ``event_id`` is derived from the Airflow *logical date*, which is identical
    across retries of the same task run, so a retry produces the same id and the
    consumer's INSERT ... ON CONFLICT DO NOTHING makes it harmless. (time.time()
    would differ on every retry and defeat deduplication.)
    """
    if logical_date.tzinfo is None:
        logical_date = logical_date.replace(tzinfo=timezone.utc)
    fetched_at = fetched_at or datetime.now(timezone.utc)
    return {
        "event_id": f"{symbol}:{logical_date.astimezone(timezone.utc).isoformat()}",
        "symbol": symbol,
        "price": price,
        "recorded_at": fetched_at.astimezone(timezone.utc).isoformat(),
    }


def publish_event(event, topic=TOPIC, bootstrap=BOOTSTRAP, producer_factory=KafkaProducer):
    """Send *event* and block until the broker acknowledges it, or raise."""
    producer = producer_factory(
        bootstrap_servers=[bootstrap],
        acks="all",
        retries=5,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8"),
    )
    try:
        metadata = producer.send(topic, key=event["event_id"], value=event).get(
            timeout=SEND_TIMEOUT_S
        )
        log.info(
            "Delivered %s to %s[%s]@%s", event["event_id"], metadata.topic,
            metadata.partition, metadata.offset,
        )
        return metadata
    finally:
        producer.close()


def fetch_and_publish(logical_date):
    """Entry point used by the Airflow task."""
    price = fetch_price()
    event = build_event(SYMBOL, price, logical_date)
    publish_event(event)
    return event
