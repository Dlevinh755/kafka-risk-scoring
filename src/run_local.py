"""Score the stream file without Kafka: same scoring code, same output files.

    python -m src.run_local

This is the fallback when Docker is not available, and the quickest way to see the scoring logic work.
"""
from __future__ import annotations

import sys
import time
from itertools import batched
from pathlib import Path

from src import summary
from src.log import configure_logging, get_logger
from src.output import OutputWriter
from src.scoring import ModelLoadError, Scorer
from src.settings import Settings
from src.stream_file import count_rows, encode, read_rows


def run(settings: Settings, scorer: Scorer) -> dict:
    log = get_logger()
    total = count_rows(settings.stream_csv)
    log.info("starting", source=Path(settings.stream_csv).name, records=total, model_version=scorer.model_version,
             flag_threshold=round(scorer.threshold, 3))

    counts = {"ok": 0, "degraded": 0, "dead_letter": 0, "duplicate": 0}
    started = last_report = time.monotonic()
    processed = 0
    with OutputWriter(settings.output_dir, clean=True) as out:
        for batch in batched(read_rows(settings.stream_csv), settings.batch_size):
            for outcome in scorer.handle_many([encode(row) for row in batch], skip=out.seen):
                if not out.write(outcome):
                    counts["duplicate"] += 1
                elif outcome.kind == "dead_letter":
                    counts["dead_letter"] += 1
                    log.warning("dead_letter", session_id=outcome.session_id, reasons=outcome.row["reasons"])
                else:
                    counts[outcome.row["status"]] += 1
                    if outcome.row["status"] == "degraded":
                        log.warning("degraded", session_id=outcome.session_id, reasons=outcome.row["degraded_reasons"])
            processed += len(batch)
            now = time.monotonic()
            if now - last_report >= settings.progress_interval_s:
                last_report = now
                log.info("progress", processed=f"{processed}/{total}", rate=f"{processed / (now - started):.0f}/s", **counts)
    log.info("done", seconds=round(time.monotonic() - started, 1), **counts)
    return summary.compute(settings.output_dir, settings.stream_csv)


def main() -> None:
    settings = Settings()
    configure_logging(settings.log_format)
    try:
        scorer = Scorer.load(settings)
    except ModelLoadError as e:
        get_logger().error("model_load_failed", error=str(e))
        sys.exit(2)
    result = run(settings, scorer)
    print(summary.format_report(result))
    sys.exit(0 if result["passed"] else 1)


if __name__ == "__main__":
    main()
