"""Output files: one JSON object per line.

Writing is idempotent per session_id: a session already in scored.jsonl is skipped, so a restart that
re-delivers records (at-least-once) does not produce duplicates.
"""
from __future__ import annotations

import json
from pathlib import Path

from src.scoring import Outcome

SCORED = "scored.jsonl"
DEAD_LETTER = "dead_letter.jsonl"


def read_jsonl(path: Path):
    """Yield the objects of a JSON-lines file; unreadable lines (such as a half-written last line) are skipped."""
    if not path.exists():
        return
    with path.open(encoding="utf-8") as f:
        for line in f:
            try:
                obj = json.loads(line)
            except ValueError:
                continue
            if isinstance(obj, dict):
                yield obj


class OutputWriter:
    def __init__(self, output_dir: Path, clean: bool = False):
        self.dir = Path(output_dir)
        self.dir.mkdir(parents=True, exist_ok=True)
        self.scored_path, self.dead_letter_path = self.dir / SCORED, self.dir / DEAD_LETTER
        if clean:
            for p in (self.scored_path, self.dead_letter_path):
                p.unlink(missing_ok=True)
        self.seen = {r["session_id"] for r in read_jsonl(self.scored_path) if "session_id" in r}
        self._scored = self._open(self.scored_path)
        self._dead = self._open(self.dead_letter_path)

    @staticmethod
    def _open(path: Path):
        needs_newline = path.exists() and path.stat().st_size > 0 and path.read_bytes()[-1:] != b"\n"
        f = path.open("a", encoding="utf-8", newline="\n")
        if needs_newline:  # a crash left a half-written last line: start the next record on a fresh line
            f.write("\n")
        return f

    def write(self, outcome: Outcome) -> bool:
        """Append the outcome. Returns False when it was a duplicate and was skipped."""
        if outcome.kind == "duplicate":
            return False
        if outcome.kind == "scored":
            sid = outcome.row["session_id"]
            if sid in self.seen:
                return False
            self.seen.add(sid)
            target = self._scored
        else:
            target = self._dead
        target.write(json.dumps(outcome.row, ensure_ascii=False) + "\n")
        target.flush()  # on disk (as far as the OS is concerned) before the caller commits its offset
        return True

    def close(self) -> None:
        self._scored.close()
        self._dead.close()

    def __enter__(self) -> "OutputWriter":
        return self

    def __exit__(self, *exc) -> None:
        self.close()
