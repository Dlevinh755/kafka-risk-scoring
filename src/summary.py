"""Summarise the output files and check that nothing was lost.

    python -m src.summary        # prints the report, exit code 1 if the check fails
"""
from __future__ import annotations

import csv
import statistics
import sys
from collections import Counter
from datetime import datetime
from pathlib import Path

from src.output import DEAD_LETTER, SCORED, read_jsonl
from src.settings import Settings


def _percentile(values: list[float], q: float) -> float:
    ordered = sorted(values)
    return ordered[min(len(ordered) - 1, int(q * len(ordered)))]


def _shown(path: Path) -> str:
    """The path relative to the current directory when it is inside it (shorter and not machine specific)."""
    try:
        return path.resolve().relative_to(Path.cwd().resolve()).as_posix()
    except ValueError:
        return str(path)


def compute(output_dir: Path, stream_csv: Path) -> dict:
    scored = list(read_jsonl(Path(output_dir) / SCORED))
    dead = list(read_jsonl(Path(output_dir) / DEAD_LETTER))
    with Path(stream_csv).open(newline="", encoding="utf-8") as f:
        stream_ids = [row["session_id"] for row in csv.DictReader(f) if row.get("session_id")]

    scored_ids = [r["session_id"] for r in scored]
    duplicates = sorted(i for i, n in Counter(scored_ids).items() if n > 1)
    accounted = set(scored_ids) | {r["session_id"] for r in dead if r.get("session_id")}
    missing = sorted(set(stream_ids) - accounted)
    invalid_scores = sum(1 for r in scored if not 0.0 <= r["risk_score"] <= 1.0)

    latencies = [r["latency_ms"] for r in scored if "latency_ms" in r]
    times = [datetime.fromisoformat(r["scored_at"]) for r in scored if "scored_at" in r]
    span = (max(times) - min(times)).total_seconds() if len(times) > 1 else 0.0

    return {
        "stream_records": len(stream_ids),
        "ok": sum(1 for r in scored if r["status"] == "ok"),
        "degraded": sum(1 for r in scored if r["status"] == "degraded"),
        "dead_letter": len(dead),
        "flagged": sum(1 for r in scored if r["is_flagged"]),
        "latency_p50_ms": statistics.median(latencies) if latencies else None,
        "latency_p95_ms": _percentile(latencies, 0.95) if latencies else None,
        "records_per_second": len(scored) / span if span > 0 else None,
        "duplicates": duplicates, "missing": missing, "invalid_scores": invalid_scores,
        "passed": not duplicates and not missing and not invalid_scores,
        "output_dir": str(output_dir),
    }


def format_report(s: dict) -> str:
    def line(label: str, value) -> str:
        return f"  {label:<26}{value}"

    lat = "n/a" if s["latency_p50_ms"] is None else f"p50 {s['latency_p50_ms']:.1f} ms, p95 {s['latency_p95_ms']:.1f} ms"
    rate = "n/a" if s["records_per_second"] is None else f"{s['records_per_second']:.0f} records/s"
    if s["passed"]:
        verdict = "PASS (every stream session_id has exactly one result)"
    else:
        problems = []
        if s["missing"]:
            problems.append(f"{len(s['missing'])} missing, e.g. {s['missing'][:3]}")
        if s["duplicates"]:
            problems.append(f"{len(s['duplicates'])} duplicated, e.g. {s['duplicates'][:3]}")
        if s["invalid_scores"]:
            problems.append(f"{s['invalid_scores']} scores outside [0, 1]")
        verdict = "FAIL: " + "; ".join(problems)
    return "\n".join([
        "=" * 64,
        "  SUMMARY",
        line("stream records", s["stream_records"]),
        line("scored, ok", s["ok"]),
        line("scored, degraded", s["degraded"]),
        line("dead letter", s["dead_letter"]),
        line("flagged (is_flagged)", s["flagged"]),
        line("latency per record", lat),
        line("throughput", rate),
        line("completeness check", verdict),
        line("scored output", _shown(Path(s["output_dir"]) / SCORED)),
        line("dead-letter output", _shown(Path(s["output_dir"]) / DEAD_LETTER)),
        "=" * 64,
    ])


def main() -> None:
    settings = Settings()
    summary = compute(settings.output_dir, settings.stream_csv)
    print(format_report(summary))
    sys.exit(0 if summary["passed"] else 1)


if __name__ == "__main__":
    main()
