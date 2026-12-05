"""Read the stream CSV the way a message source would: one record per row, every value as text."""
from __future__ import annotations

import csv
import json
from collections.abc import Iterator
from pathlib import Path


def read_rows(path: Path) -> Iterator[dict]:
    with Path(path).open(newline="", encoding="utf-8") as f:
        yield from csv.DictReader(f, restkey="_extra")


def encode(row: dict) -> bytes:
    return json.dumps(row, ensure_ascii=False).encode("utf-8")


def count_rows(path: Path) -> int:
    with Path(path).open(newline="", encoding="utf-8") as f:
        return sum(1 for _ in csv.reader(f)) - 1
