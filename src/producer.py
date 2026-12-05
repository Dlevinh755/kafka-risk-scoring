"""Replay the stream file into Kafka.

    python -m src.producer                # send data/stream_sessions.csv to the raw topic at REPLAY_RATE records/s
    python -m src.producer --inject-bad   # send a few deliberately broken messages into a running pipeline

Rows are sent exactly as read (every value as text, nothing validated here), so malformed records reach the
scorer intact. Messages are keyed by account_id: all sessions of an account land in one partition, in order.
When the file is finished, one end-of-stream marker is sent to every partition so the scorer knows when it is done.
"""
from __future__ import annotations

import argparse
import sys
import time

from confluent_kafka import KafkaException, Producer
from confluent_kafka.admin import AdminClient

from src.log import configure_logging, get_logger
from src.settings import Settings
from src.stream_file import count_rows, encode, read_rows

MARKER_HEADER = "marker"
END_OF_STREAM = b"end-of-stream"

# (what is wrong, message bytes, what the scorer should do with it)
POISON_MESSAGES = [
    ("binary garbage, not JSON", b"\xff\xfe\x00 this is not json", "dead letter"),
    ("JSON, but not an object", b"[1, 2, 3]", "dead letter"),
    ("no session_id", b'{"account_id": "acct_x", "handshake_ms": "12"}', "dead letter"),
    ("a list where a single value belongs", b'{"session_id": "poison-list", "handshake_ms": [1, 2, 3]}', "dead letter"),
    ("unreadable fields but identifiable", b'{"session_id": "poison-degraded", "event_ts": "tomorrow", "sensor_payload": "{\\"gyro\\":"}',
     "scored, status degraded"),
]


def wait_for_topic(settings: Settings, timeout_s: float = 60.0) -> int:
    """Wait until the broker answers and the topic exists; return its partition count."""
    log = get_logger()
    admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap_servers})
    deadline = time.monotonic() + timeout_s
    while True:
        try:
            topic = admin.list_topics(settings.raw_topic, timeout=5).topics.get(settings.raw_topic)
            if topic is not None and topic.error is None and topic.partitions:
                return len(topic.partitions)
            reason = "the topic does not exist yet"
        except KafkaException as e:
            reason = f"no answer from the broker ({e.args[0].str() if e.args else e})"
        if time.monotonic() > deadline:
            raise SystemExit(f"Kafka is not ready at {settings.kafka_bootstrap_servers} for topic "
                             f"{settings.raw_topic}: {reason}. Start it with `make run`.")
        log.info("waiting_for_kafka", bootstrap=settings.kafka_bootstrap_servers, reason=reason)
        time.sleep(2)


def _producer(settings: Settings) -> Producer:
    # Idempotent producer: a retry inside the client cannot create a duplicate or reorder messages.
    # log_level 3 = errors only: right after the broker starts, the client logs a harmless warning while it retries.
    return Producer({"bootstrap.servers": settings.kafka_bootstrap_servers, "enable.idempotence": True,
                     "acks": "all", "linger.ms": 5, "client.id": "replayer", "log_level": 3})


def replay(settings: Settings) -> int:
    log = get_logger()
    partitions = wait_for_topic(settings)
    total = count_rows(settings.stream_csv)
    rate = settings.replay_rate
    failures: list[str] = []

    def on_delivery(err, _msg):
        if err is not None:
            failures.append(str(err))

    producer = _producer(settings)
    eta = f"{total / rate:.0f}s" if rate > 0 else "as fast as possible"
    log.info("replay_start", records=total, rate=f"{rate:g}/s" if rate > 0 else "unlimited", eta=eta,
             topic=settings.raw_topic, partitions=partitions)

    started = last_report = time.monotonic()
    sent = 0
    for i, row in enumerate(read_rows(settings.stream_csv)):
        if rate > 0:  # pace against a fixed schedule so the average rate holds even if one sleep runs long
            delay = started + i / rate - time.monotonic()
            if delay > 0:
                time.sleep(delay)
        key = (row.get("account_id") or "").strip() or None
        while True:
            try:
                producer.produce(settings.raw_topic, value=encode(row), key=key, on_delivery=on_delivery)
                break
            except BufferError:  # the local queue is full: let it drain, then retry
                producer.poll(0.5)
        producer.poll(0)
        sent += 1
        now = time.monotonic()
        if now - last_report >= settings.progress_interval_s:
            last_report = now
            log.info("replay_progress", sent=f"{sent}/{total}", rate=f"{sent / (now - started):.0f}/s")

    producer.flush(60)
    for partition in range(partitions):  # one marker per partition: ordering is only guaranteed within a partition
        producer.produce(settings.raw_topic, value=b"", partition=partition, headers=[(MARKER_HEADER, END_OF_STREAM)],
                         on_delivery=on_delivery)
    producer.flush(60)
    if failures:
        log.error("replay_failed", undelivered=len(failures), first_error=failures[0])
        raise SystemExit(1)
    log.info("replay_done", sent=sent, seconds=round(time.monotonic() - started, 1))
    return sent


def inject_bad(settings: Settings) -> None:
    log = get_logger()
    wait_for_topic(settings)
    producer = _producer(settings)
    for description, value, expected in POISON_MESSAGES:
        producer.produce(settings.raw_topic, value=value)
        log.info("injected", problem=description, expected=expected)
    producer.flush(30)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--inject-bad", action="store_true", help="send a few broken messages instead of replaying the file")
    args = parser.parse_args()
    settings = Settings()
    configure_logging(settings.log_format)
    inject_bad(settings) if args.inject_bad else replay(settings)
    sys.exit(0)


if __name__ == "__main__":
    main()
