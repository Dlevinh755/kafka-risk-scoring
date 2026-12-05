from pathlib import Path

import pytest

from src.features import read_raw_csv

DATA = Path(__file__).resolve().parent.parent / "data"


@pytest.fixture(scope="session")
def raw_train():
    return read_raw_csv(DATA / "sessions_train.csv")


@pytest.fixture(scope="session")
def raw_stream():
    return read_raw_csv(DATA / "stream_sessions.csv")
