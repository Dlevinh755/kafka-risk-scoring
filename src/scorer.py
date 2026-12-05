"""Kafka consumer that scores each message and writes the result.

    python -m src.scorer

Behaviour:
  - the model is loaded first; if it cannot be, the process stops with a clear message (before touching Kafka)
  - messages are taken in small batches and scored with one model call; each result is written and flushed, and only
    then is the offset committed (at-least-once: a restart re-reads at most the last few messages, and sessions already
    written are skipped before they can count twice in the per-account history)
  - the per-account history is in memory; at start-up it is rebuilt from scored.jsonl
  - a bad record never stops the loop; a broker that is down or slow only produces warnings while the client reconnects
  - when the end-of-stream marker has arrived on every assigned partition, a summary is printed and the scorer
    keeps running (it is a service); Ctrl+C or SIGTERM finishes the current message, commits and exits cleanly
"""
from __future__ import annotations

import signal
import sys
import time
from collections import Counter

from confluent_kafka import Consumer, KafkaException

from src import summary
from src.log import configure_logging, get_logger
from src.output import OutputWriter, read_jsonl
from src.producer import END_OF_STREAM, MARKER_HEADER
from src.scoring import ModelLoadError, Scorer
from src.settings import Settings

COMMIT_EVERY_MESSAGES = 100
COMMIT_EVERY_SECONDS = 1.0
ERROR_LOG_INTERVAL_S = 10.0
IDLE_LOG_INTERVAL_S = 30.0  # while nothing arrives, log a heartbeat this often instead of every progress interval


def is_end_marker(message) -> bool:
    return any(k == MARKER_HEADER and v == END_OF_STREAM for k, v in (message.headers() or []))


def total_lag(consumer: Consumer) -> int | None:
    """Messages on the assigned partitions that have not been read yet (None if not known yet)."""
    try:
        lag = 0
        for tp in consumer.assignment():
            _, high = consumer.get_watermark_offsets(tp, cached=True)
            position = consumer.position([tp])[0].offset
            if high >= 0 and position >= 0:
                lag += max(0, high - position)
        return lag
    except KafkaException:
        return None


def consume(settings: Settings, scorer: Scorer, should_stop=lambda: False, exit_on_end: bool = False) -> dict | None:
    """Run the loop. Returns the summary dict if `exit_on_end` and the end marker was reached."""
    log = get_logger()
    consumer = Consumer({
        "bootstrap.servers": settings.kafka_bootstrap_servers,
        "group.id": settings.consumer_group,
        "enable.auto.commit": False,      # offsets are committed by us, after the output is written
        "auto.offset.reset": "earliest",  # a new group reads the topic from the start
        "session.timeout.ms": 10000,      # a crashed scorer is replaced after 10 s, not the default 45 s
        "client.id": "scorer",
    })
    consumer.subscribe([settings.raw_topic])
    log.info("scorer_start", topic=settings.raw_topic, group=settings.consumer_group, model_version=scorer.model_version,
             flag_threshold=round(scorer.threshold, 3), bootstrap=settings.kafka_bootstrap_servers)

    counts: Counter = Counter()
    markers: set[int] = set()
    reported_end = False
    result = None
    uncommitted = 0
    started = last_commit = last_report = last_logged = last_error = time.monotonic()
    last_processed = 0

    def commit():
        nonlocal uncommitted, last_commit
        if uncommitted:
            consumer.commit(asynchronous=False)  # commits the positions: everything handled so far has been written
            uncommitted = 0
        last_commit = time.monotonic()

    try:
        with OutputWriter(settings.output_dir) as out:
            # The per-account history lives in memory. After a restart it is rebuilt from what was already written, so the
            # first record after the restart is compared with the same past as in an uninterrupted run.
            restored = scorer.restore_history(read_jsonl(out.scored_path))
            if restored:
                log.info("history_restored", sessions=restored, accounts=len(scorer.history))
            while not should_stop():
                # Take whatever has arrived (up to batch_size, waiting at most 0.2 s) and score it with one model call.
                messages = consumer.consume(settings.batch_size, 0.2)
                now = time.monotonic()
                payloads = []
                for message in messages:
                    if message.error():
                        if message.error().fatal():
                            raise KafkaException(message.error())
                        if now - last_error >= ERROR_LOG_INTERVAL_S:  # the client reconnects by itself; do not flood the log
                            last_error = now
                            log.warning("kafka_error", error=message.error().str())
                    elif is_end_marker(message):
                        markers.add(message.partition())
                        uncommitted += 1
                    else:
                        payloads.append(message.value() or b"")

                for outcome in scorer.handle_many(payloads, skip=out.seen):  # a redelivered session is skipped before it can touch the history
                    if not out.write(outcome):
                        counts["duplicate"] += 1
                    elif outcome.kind == "dead_letter":
                        counts["dead_letter"] += 1
                        log.warning("dead_letter", session_id=outcome.session_id, reasons=outcome.row["reasons"])
                    else:
                        counts[outcome.row["status"]] += 1
                        if outcome.row["status"] == "degraded":
                            log.warning("degraded", session_id=outcome.session_id, reasons=outcome.row["degraded_reasons"])
                uncommitted += len(payloads)  # every output line is already flushed, so these offsets may be committed

                if not messages:
                    commit()  # idle: do not hold back offsets of work that is already written

                if uncommitted >= COMMIT_EVERY_MESSAGES or (uncommitted and now - last_commit >= COMMIT_EVERY_SECONDS):
                    commit()

                if now - last_report >= settings.progress_interval_s:
                    processed = sum(counts.values())
                    if processed != last_processed or now - last_logged >= IDLE_LOG_INTERVAL_S:
                        log.info("progress", processed=processed, rate=f"{(processed - last_processed) / (now - last_report):.0f}/s",
                                 lag=total_lag(consumer), ok=counts["ok"], degraded=counts["degraded"],
                                 dead_letter=counts["dead_letter"])
                        last_logged = now
                    last_processed, last_report = processed, now

                assigned = {tp.partition for tp in consumer.assignment()}
                if assigned and assigned <= markers and not reported_end:
                    reported_end = True
                    commit()
                    result = summary.compute(settings.output_dir, settings.stream_csv)
                    log.info("end_of_stream", processed=sum(counts.values()), seconds=round(now - started, 1))
                    print(summary.format_report(result), flush=True)
                    if exit_on_end:
                        return result
                    log.info("still_running", hint="the scorer keeps waiting for new messages; Ctrl+C to stop")
    finally:
        commit()
        consumer.close()
        log.info("scorer_stopped", processed=sum(counts.values()), **{k: counts[k] for k in ("ok", "degraded", "dead_letter")})
    return result


def main() -> None:
    settings = Settings()
    configure_logging(settings.log_format)
    log = get_logger()

    try:
        scorer = Scorer.load(settings)  # first: no point in connecting to Kafka without a usable model
    except ModelLoadError as e:
        log.error("model_load_failed", error=str(e))
        sys.exit(2)

    stop = False

    def request_stop(signum, _frame):
        nonlocal stop
        stop = True
        log.info("shutdown_requested", signal=signal.Signals(signum).name)

    signal.signal(signal.SIGINT, request_stop)
    signal.signal(signal.SIGTERM, request_stop)
    consume(settings, scorer, should_stop=lambda: stop)


if __name__ == "__main__":
    main()
