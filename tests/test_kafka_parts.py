"""Parts of the Kafka pipeline that need no broker."""
import csv

import pytest

from src.producer import END_OF_STREAM, MARKER_HEADER, POISON_MESSAGES
from src.scorer import is_end_marker
from src.scoring import Scorer
from src.settings import Settings
from src.stream_file import count_rows, encode, read_rows


@pytest.fixture(scope="module")
def scorer():
    return Scorer.load(Settings())


class FakeMessage:
    def __init__(self, headers):
        self._headers = headers

    def headers(self):
        return self._headers


def test_end_marker_is_recognised_by_its_header_only():
    assert is_end_marker(FakeMessage([(MARKER_HEADER, END_OF_STREAM)]))
    assert not is_end_marker(FakeMessage(None))
    assert not is_end_marker(FakeMessage([]))
    assert not is_end_marker(FakeMessage([(MARKER_HEADER, b"something else")]))
    assert not is_end_marker(FakeMessage([("other", END_OF_STREAM)]))


@pytest.mark.parametrize("problem,value,expected", POISON_MESSAGES)
def test_each_message_that_inject_bad_sends_ends_up_where_it_says(scorer, problem, value, expected):
    outcome = scorer.handle(value)
    if expected == "dead letter":
        assert outcome.kind == "dead_letter", problem
    else:
        assert outcome.kind == "scored" and outcome.row["status"] == "degraded", problem


def test_stream_rows_keep_every_value_as_text(tmp_path):
    path = tmp_path / "s.csv"
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["session_id", "handshake_ms", "sensor_payload"])
        w.writerow(["a", "N/A", '{"gyro":'])
        w.writerow(["b", "12.5"])  # a short row: the missing cells become None, nothing raises
    rows = list(read_rows(path))
    assert count_rows(path) == 2
    assert rows[0] == {"session_id": "a", "handshake_ms": "N/A", "sensor_payload": '{"gyro":'}
    assert rows[1]["sensor_payload"] is None
    assert encode(rows[0]).decode() == '{"session_id": "a", "handshake_ms": "N/A", "sensor_payload": "{\\"gyro\\":"}'
