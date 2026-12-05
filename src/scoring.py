"""Score incoming messages. Used by both `run_local` and the Kafka scorer.

A message becomes exactly one outcome and `handle_many` (`handle` is a batch of one) never raises:
  scored       status "ok", or "degraded" when a field the model uses was missing or unreadable (reasons listed)
  dead_letter  the record cannot be identified (no session_id, not JSON) or scoring itself failed
  duplicate    a session that was already scored (a redelivered message); not scored again and not counted in the history
Failing to *load* the model is different: that stops the process at startup with a clear message.

The scorer is stateful in one way: it keeps a running mean per account (history.py), so each record is compared with the earlier
sessions of its account. Records must therefore be handled in arrival order. Each scored line carries what the history needs
(`account_id`, `observed`), so the state can be rebuilt from scored.jsonl after a restart (`restore_history`).
"""
from __future__ import annotations

import json
import math
import platform
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any

import joblib
import numpy as np
import pandas as pd
import sklearn
from pydantic import ValidationError

from src import features as F
from src import history as H
from src.schemas import RawSession, describe_errors
from src.settings import Settings

RAW_PREVIEW_CHARS = 1000


class ModelLoadError(RuntimeError):
    """The model cannot be used. Raised at startup, never while scoring."""


@dataclass(frozen=True)
class Outcome:
    kind: str  # "scored", "dead_letter" or "duplicate"
    row: dict[str, Any]

    @property
    def session_id(self) -> str | None:
        return self.row.get("session_id")


def now_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="milliseconds")


def _environment_problems(meta: dict) -> list[str]:
    problems = []
    trained_py = ".".join(str(meta.get("python", "")).split(".")[:2])
    current_py = ".".join(platform.python_version().split(".")[:2])
    if trained_py != current_py:
        problems.append(f"Python {trained_py} (trained) vs {current_py} (running)")
    current = {"scikit-learn": sklearn.__version__, "numpy": np.__version__, "pandas": pd.__version__, "joblib": joblib.__version__}
    for lib, trained in meta.get("libraries", {}).items():
        if lib in current and current[lib] != trained:
            problems.append(f"{lib} {trained} (trained) vs {current[lib]} (running)")
    return problems


class Scorer:
    def __init__(self, model, model_version: str, threshold: float):
        self.model = model
        self.model_version = model_version
        self.threshold = threshold
        self.history = H.AccountHistory()  # what each account did in its earlier sessions; empty at start-up

    @classmethod
    def load(cls, settings: Settings) -> "Scorer":
        try:
            meta = json.loads(settings.model_meta_path.read_text(encoding="utf-8"))
        except (OSError, ValueError) as e:
            raise ModelLoadError(f"cannot read the model metadata at {settings.model_meta_path}: {e}") from e

        problems = _environment_problems(meta)
        if problems:
            raise ModelLoadError(
                "this environment differs from the one the model was trained in: " + "; ".join(problems)
                + ". Install the pinned requirements.txt, or retrain with `make train`.")

        if list(meta.get("history_features", [])) != F.HISTORY_FEATURES:
            raise ModelLoadError(
                f"the model was trained with history features {meta.get('history_features')} but this code tracks {F.HISTORY_FEATURES}. "
                "Retrain with `make train`.")

        if not settings.model_path.is_file():
            raise ModelLoadError(f"model file not found: {settings.model_path}. Train it with `make train`.")
        try:
            model = joblib.load(settings.model_path)
            model.predict_proba(pd.DataFrame([{}]))  # smoke test: an empty record must still score
        except Exception as e:  # a corrupt or incompatible pickle can fail in many ways
            raise ModelLoadError(f"cannot load the model at {settings.model_path}: {type(e).__name__}: {e}") from e

        threshold = settings.risk_threshold if settings.risk_threshold is not None else float(meta["threshold"])
        return cls(model, str(meta["model_version"]), threshold)

    def restore_history(self, rows) -> int:
        """Rebuild the per-account history from the rows of scored.jsonl, in file order. Returns the sessions counted."""
        counted = 0
        for row in rows:
            if H.account_key(row.get("account_id")) and "observed" in row:
                self.history.update(row["account_id"], H.from_json(row["observed"]))
                counted += 1
        return counted

    def handle(self, payload: bytes | str | dict, skip=()) -> Outcome:
        """One message. Same code path as `handle_many`, with a batch of one."""
        return self.handle_many([payload], skip)[0]

    def handle_many(self, payloads: list[bytes | str | dict], skip=()) -> list[Outcome]:
        """Score a batch with one model call (much cheaper than one call per record). Returns one outcome per
        payload, in order. If the model call fails, records are retried one by one so only the guilty one is lost.

        `skip` holds the session_ids already scored (the writer's `seen`): such a record, and a repeat of a session inside this
        batch, gives a "duplicate" outcome and changes nothing, so a redelivery cannot be counted twice in the account history.
        The history is only updated when the whole batch was scored."""
        started = time.perf_counter()
        outcomes: list[Outcome | None] = [None] * len(payloads)
        pending = []  # (index, original object, session_id, fields, reasons, observed, n_past) for records that can be scored
        history = self.history.transaction()
        in_batch: set[str] = set()

        for i, payload in enumerate(payloads):
            try:
                obj = payload if isinstance(payload, dict) else json.loads(payload)
            except ValueError:  # includes UnicodeDecodeError
                outcomes[i] = self._dead_letter(payload, ["message is not valid JSON"])
                continue
            try:
                record = RawSession.model_validate(obj)
            except ValidationError as e:
                sid = obj.get("session_id") if isinstance(obj, dict) else None
                readable_id = sid.strip() if isinstance(sid, str) and sid.strip() else None  # keep it for traceability
                outcomes[i] = self._dead_letter(obj, describe_errors(e), session_id=readable_id)
                continue
            if record.session_id in skip or record.session_id in in_batch:
                outcomes[i] = Outcome("duplicate", {"session_id": record.session_id})
                continue
            in_batch.add(record.session_id)
            fields = record.model_dump()
            try:
                reasons = F.find_issues(fields)
                observed = H.history_values(F.featurize_row(fields))
                deviations, n_past = history.observe(record.account_id, observed)
                fields.update(deviations)  # the model reads the dev_* columns
                pending.append((i, obj, record.session_id, fields, reasons, observed, n_past))
            except Exception as e:  # one broken record must never stop the stream
                outcomes[i] = self._dead_letter(obj, [f"scoring error: {type(e).__name__}: {e}"], session_id=record.session_id)

        if pending:
            try:
                scores = self._predict([fields for _, _, _, fields, *_ in pending])
                history.commit()  # the batch was scored: now its records count as earlier sessions
            except Exception as e:  # the history transaction is dropped with the batch, so nothing is half counted
                if len(pending) > 1:  # find the record that breaks the model call; the others still get scored
                    for i, *_ in pending:
                        outcomes[i] = self.handle_many([payloads[i]], skip)[0]
                else:
                    i, obj, sid, *_ = pending[0]
                    outcomes[i] = self._dead_letter(obj, [f"scoring error: {type(e).__name__}: {e}"], session_id=sid)
                pending = []
            for (i, _, sid, fields, reasons, observed, n_past), score in zip(pending, scores if pending else []):
                outcomes[i] = Outcome("scored", {
                    "session_id": sid,
                    "risk_score": round(score, 6),
                    "is_flagged": score >= self.threshold,
                    "status": "degraded" if reasons else "ok",
                    "degraded_reasons": reasons,
                    "model_version": self.model_version,
                    "scored_at": now_iso(),
                    "latency_ms": 0.0,
                    # what the history needs to be rebuilt from this file, and how much history this session had
                    "account_id": H.account_key(fields.get("account_id")),
                    "n_past": n_past,
                    "observed": H.to_json(observed),
                })

        elapsed_ms = round((time.perf_counter() - started) * 1000, 2)  # the time each record spent in the scorer
        for outcome in outcomes:
            if outcome.kind == "scored":
                outcome.row["latency_ms"] = elapsed_ms
        return outcomes

    def _predict(self, records: list[dict]) -> list[float]:
        scores = [float(p) for p in self.model.predict_proba(pd.DataFrame(records))[:, 1]]
        if not all(math.isfinite(s) for s in scores):
            raise ValueError("score is not finite")
        return scores

    @staticmethod
    def _dead_letter(raw: Any, reasons: list[str], session_id: str | None = None) -> Outcome:
        if isinstance(raw, bytes):
            raw = raw.decode("utf-8", errors="replace")
        elif not isinstance(raw, str):
            raw = json.dumps(raw, default=str, ensure_ascii=False)
        row = {"received_at": now_iso(), "reasons": reasons, "raw": raw[:RAW_PREVIEW_CHARS]}
        if session_id:
            row = {"session_id": session_id, **row}
        return Outcome("dead_letter", row)
