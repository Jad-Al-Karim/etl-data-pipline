"""Kafka -> PostgreSQL loader.

At-least-once delivery + idempotent inserts = effectively-once rows:
  * offsets are committed manually, only after the row is committed in Postgres;
  * a message that can never succeed is written to a dead-letter topic *before*
    its offset is committed, so nothing is silently dropped;
  * transient failures (DB/Kafka down) re-read the same message with backoff.
"""
import logging
import os
import pathlib
import signal
import sys
import threading
import time

from kafka import KafkaConsumer, KafkaProducer, TopicPartition
from kafka.errors import KafkaError, NoBrokersAvailable
from kafka.structs import OffsetAndMetadata

from app.db import PoisonError, Store, TransientError, connect, run_migrations
from app.events import InvalidEvent, parse_event

log = logging.getLogger("consumer")

HEARTBEAT_FILE = pathlib.Path(os.environ.get("HEARTBEAT_FILE", "/tmp/consumer.heartbeat"))


def env(name, default=None):
    value = os.environ.get(name, default)
    if value is None:
        sys.exit(f"missing required environment variable {name}")
    return value


class DeadLetterQueue:
    def __init__(self, bootstrap, topic):
        self._topic = topic
        self._producer = KafkaProducer(bootstrap_servers=[bootstrap], acks="all", retries=5)

    def send(self, record, reason):
        headers = [
            ("error", reason.encode("utf-8")[:500]),
            ("source_topic", record.topic.encode()),
            ("source_partition", str(record.partition).encode()),
            ("source_offset", str(record.offset).encode()),
        ]
        try:
            self._producer.send(self._topic, value=record.value, key=record.key, headers=headers).get(timeout=15)
        except KafkaError as exc:
            raise TransientError(f"could not write to dead-letter topic: {exc}") from exc

    def close(self):
        self._producer.close()


def handle_record(record, store, dlq):
    """Process one record. Returns normally when its offset is safe to commit;
    raises TransientError when it must be retried."""
    try:
        try:
            event = parse_event(record.value)
        except InvalidEvent:
            raise
        except Exception as exc:  # a parser bug must not crash-loop the consumer
            raise InvalidEvent(f"unexpected {type(exc).__name__} while parsing: {exc}") from exc
        written = store.insert(event)
        log.info("%s %s (offset %d)", "Saved" if written else "Duplicate, skipped",
                 event.event_id, record.offset)
    except (InvalidEvent, PoisonError) as exc:
        log.error("Poison message at %s[%d]@%d -> dead-letter topic: %s",
                  record.topic, record.partition, record.offset, exc)
        dlq.send(record, str(exc))


def run(consumer, store, dlq, stop, backoff_max_s=30.0):
    backoff = 1.0
    while not stop.is_set():
        HEARTBEAT_FILE.touch()
        batch = consumer.poll(timeout_ms=1000, max_records=50)
        for tp, records in batch.items():
            for record in records:
                if stop.is_set():
                    return
                try:
                    handle_record(record, store, dlq)
                except TransientError as exc:
                    log.warning("Transient failure at offset %d, retrying in %.0fs: %s",
                                record.offset, backoff, exc)
                    consumer.seek(tp, record.offset)  # re-read this message next poll
                    stop.wait(backoff)
                    backoff = min(backoff * 2, backoff_max_s)
                    break  # drop the rest of this batch; seek re-delivers it
                backoff = 1.0
                try:
                    consumer.commit({tp: OffsetAndMetadata(record.offset + 1, "")})
                except KafkaError as exc:
                    # Safe: re-delivery after a restart is deduplicated by event_id.
                    log.warning("Offset commit failed (will retry with the next one): %s", exc)


def main():
    logging.basicConfig(level=env("LOG_LEVEL", "INFO"),
                        format="%(asctime)s %(levelname)s %(name)s: %(message)s")
    logging.getLogger("kafka").setLevel(logging.WARNING)  # coordinator chatter
    stop = threading.Event()
    for sig in (signal.SIGTERM, signal.SIGINT):
        signal.signal(sig, lambda *_: stop.set())

    dsn = (f"dbname={env('POSTGRES_DB')} user={env('POSTGRES_USER')} "
           f"password={env('POSTGRES_PASSWORD')} host={env('POSTGRES_HOST', 'postgres')} "
           f"port={env('POSTGRES_PORT', '5432')}")
    bootstrap = env("KAFKA_BOOTSTRAP_SERVERS", "broker:19092")
    topic = env("KAFKA_TOPIC", "market_data")
    dlq_topic = env("KAFKA_DLQ_TOPIC", "market_data.dlq")

    HEARTBEAT_FILE.touch()
    conn = connect(dsn, stop=stop, on_wait=HEARTBEAT_FILE.touch)
    try:
        run_migrations(conn, env("MIGRATIONS_DIR", "/app/migrations"))
    finally:
        conn.close()

    while not stop.is_set():
        try:
            consumer = KafkaConsumer(
                topic, bootstrap_servers=[bootstrap], group_id=env("KAFKA_GROUP_ID", "crypto-db-writer"),
                enable_auto_commit=False, auto_offset_reset="earliest",
            )
            dlq = DeadLetterQueue(bootstrap, dlq_topic)
            break
        except NoBrokersAvailable:
            log.warning("Kafka not ready, retrying")
            HEARTBEAT_FILE.touch()
            stop.wait(2)
    else:
        return

    store = Store(dsn, stop)
    log.info("Listening on %s (group %s)", topic, env("KAFKA_GROUP_ID", "crypto-db-writer"))
    try:
        run(consumer, store, dlq, stop)
    finally:
        log.info("Shutting down")
        store.close()
        dlq.close()
        consumer.close()


if __name__ == "__main__":
    main()
