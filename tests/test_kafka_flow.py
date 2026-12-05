"""End-to-end through a real broker. Skipped when no Kafka answers at KAFKA_BOOTSTRAP_SERVERS (default localhost:9092)."""
import csv
import time
import uuid

import pytest
from confluent_kafka import KafkaException
from confluent_kafka.admin import AdminClient, NewTopic

from src.output import DEAD_LETTER, SCORED, read_jsonl
from src.producer import POISON_MESSAGES, inject_bad, replay
from src.scorer import consume
from src.scoring import Scorer
from src.settings import Settings

BAD_IDS = ["h_001175", "h_004034", "h_003290", "h_000748", "h_002317", "h_001300", "h_000386", "h_003196"]


@pytest.fixture(scope="module")
def broker():
    settings = Settings()
    try:
        AdminClient({"bootstrap.servers": settings.kafka_bootstrap_servers}).list_topics(timeout=3)
    except KafkaException:
        pytest.skip(f"no Kafka broker reachable at {settings.kafka_bootstrap_servers}")
    return settings


def create_topic(settings, partitions=3):
    name = f"test.{uuid.uuid4().hex[:8]}"
    admin = AdminClient({"bootstrap.servers": settings.kafka_bootstrap_servers})
    admin.create_topics([NewTopic(name, num_partitions=partitions, replication_factor=1)])[name].result(timeout=15)
    return name


def lines(path):
    return list(read_jsonl(path))


def test_replay_score_restart_and_poison_messages(broker, raw_stream, tmp_path):
    rows = raw_stream[raw_stream.session_id.isin(BAD_IDS)].to_dict("records")
    rows += raw_stream[~raw_stream.session_id.isin(BAD_IDS)].head(40).to_dict("records")
    csv_path = tmp_path / "stream.csv"
    with csv_path.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(raw_stream.columns))
        w.writeheader()
        w.writerows(rows)

    topic = create_topic(broker)
    settings = Settings(stream_csv=csv_path, output_dir=tmp_path / "out", raw_topic=topic, replay_rate=0,
                        consumer_group=f"g-{uuid.uuid4().hex[:6]}", progress_interval_s=1000)
    scorer = Scorer.load(settings)
    out = settings.output_dir

    # 1. replay and score: every record accounted for, the 8 bad ones degraded, nothing stops
    assert replay(settings) == len(rows)
    result = consume(settings, scorer, exit_on_end=True)
    assert result["passed"] and (result["ok"], result["degraded"], result["dead_letter"]) == (40, 8, 0)

    # 2. a new consumer group re-reads everything (like a redelivery): no duplicates are written
    again = settings.model_copy(update={"consumer_group": f"g-{uuid.uuid4().hex[:6]}"})
    result = consume(again, scorer, exit_on_end=True)
    assert result["passed"] and len(lines(out / SCORED)) == len(rows)

    # 3. poison messages sent into the running topic: broken ones go to the dead-letter file, the rest is scored
    inject_bad(settings)
    deadline = time.monotonic() + 30
    expected_dead = sum(1 for _, _, what in POISON_MESSAGES if what == "dead letter")

    def all_poison_handled():
        scored_ids = {r["session_id"] for r in lines(out / SCORED)}
        return len(lines(out / DEAD_LETTER)) >= expected_dead and "poison-degraded" in scored_ids

    consume(settings, scorer, should_stop=lambda: all_poison_handled() or time.monotonic() > deadline)
    assert len(lines(out / DEAD_LETTER)) == expected_dead
    assert "poison-degraded" in {r["session_id"] for r in lines(out / SCORED)}
