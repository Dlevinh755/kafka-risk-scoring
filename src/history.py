"""Per-account history: what an account did in its earlier sessions.

For each account we keep, for a few features (`features.HISTORY_FEATURES`), how many values have been seen and their sum.
A session's history feature is its deviation, `value - mean of the account's earlier sessions`. It is NaN for the first
session of an account and wherever the value itself is NaN. No labels are used, so it can be computed while scoring.
The evidence is in notebooks/eda.ipynb, sections 11 and 12: an account has its own normal level, and "unusual for this
account" separates the rare bad sessions better than "unusual overall".

One class serves training and serving, so the two cannot drift apart:
  - `add_history_columns` walks each account's sessions in time order (training and experiments);
  - the scorer calls `Transaction.observe` for each record in arrival order, and `commit()` only after the batch was scored,
    so a batch that fails does not leave half of its records counted.

The state is in memory. The scorer rebuilds it at start-up from the scored output file (see scoring.py).
"""
from __future__ import annotations

from datetime import datetime, timezone
from typing import Any, Mapping

import numpy as np
import pandas as pd

from src import features as F

COLUMNS = [f"dev_{c}" for c in F.HISTORY_FEATURES]
_K = len(F.HISTORY_FEATURES)
_LAST = datetime.max.replace(tzinfo=timezone.utc)  # a session without a readable timestamp is placed after the others


def account_key(account_id: Any) -> str | None:
    """The key the state is stored under, or None when the record has no usable account (it then has no history)."""
    return None if F.is_blank(account_id) else str(account_id).strip()


def history_values(features: Mapping[str, Any]) -> dict[str, float]:
    """The numbers the history tracks, taken from a featurized record (`features.featurize_row`)."""
    return {c: F.to_float(features.get(c)) for c in F.HISTORY_FEATURES}


def to_json(values: Mapping[str, float]) -> dict[str, float | None]:
    """For the output file: JSON has no NaN."""
    out: dict[str, float | None] = {}
    for c in F.HISTORY_FEATURES:
        v = F.to_float(values.get(c))
        out[c] = None if np.isnan(v) else v
    return out


def from_json(obj: Any) -> dict[str, float]:
    """Inverse of `to_json`; anything that is not a mapping gives NaN everywhere."""
    obj = obj if isinstance(obj, Mapping) else {}
    return {c: F.to_float(obj.get(c)) for c in F.HISTORY_FEATURES}


class _Account:
    __slots__ = ("sessions", "n", "s")

    def __init__(self, sessions: int = 0, n: np.ndarray | None = None, s: np.ndarray | None = None):
        self.sessions = sessions                                      # sessions seen, readable or not
        self.n = np.zeros(_K) if n is None else n                     # per feature: how many values were readable
        self.s = np.zeros(_K) if s is None else s                     # per feature: their sum

    def copy(self) -> "_Account":
        return _Account(self.sessions, self.n.copy(), self.s.copy())


def _step(account: _Account | None, x: np.ndarray) -> tuple[np.ndarray, _Account]:
    """Deviations of `x` from the account's past, and the account's state after seeing `x`. `account` is not modified."""
    new = account.copy() if account else _Account()
    past_mean = np.where(new.n > 0, new.s / np.where(new.n > 0, new.n, 1.0), np.nan)
    deviation = x - past_mean  # NaN if there is no past or the value is NaN
    seen = ~np.isnan(x)
    new.n[seen] += 1
    new.s[seen] += x[seen]
    new.sessions += 1
    return deviation, new


class AccountHistory:
    def __init__(self) -> None:
        self._accounts: dict[str, _Account] = {}

    def __len__(self) -> int:
        return len(self._accounts)

    def n_past(self, account_id: Any) -> int:
        """How many sessions of this account have been seen."""
        key = account_key(account_id)
        acc = self._accounts.get(key) if key else None
        return acc.sessions if acc else 0

    def transaction(self) -> "Transaction":
        return Transaction(self)

    def observe(self, account_id: Any, values: Mapping[str, float]) -> tuple[dict[str, float], int]:
        """One record, applied at once: (its deviations, number of earlier sessions of the account)."""
        tx = self.transaction()
        result = tx.observe(account_id, values)
        tx.commit()
        return result

    def update(self, account_id: Any, values: Mapping[str, float]) -> None:
        """Count a record without needing its deviations (rebuilding the state from the output file)."""
        self.observe(account_id, values)


class Transaction:
    """A batch of records applied one after the other, so a record sees the earlier ones of the same batch, but nothing
    reaches the history until `commit()`. Dropping the transaction undoes it."""

    def __init__(self, history: AccountHistory) -> None:
        self._history = history
        self._pending: dict[str, _Account] = {}

    def observe(self, account_id: Any, values: Mapping[str, float]) -> tuple[dict[str, float], int]:
        key = account_key(account_id)
        if key is None:
            return {col: float("nan") for col in COLUMNS}, 0
        account = self._pending.get(key) or self._history._accounts.get(key)
        n_past = account.sessions if account else 0
        deviation, new = _step(account, np.array([F.to_float(values.get(c)) for c in F.HISTORY_FEATURES]))
        self._pending[key] = new
        return {col: float(d) for col, d in zip(COLUMNS, deviation)}, n_past

    def commit(self) -> None:
        self._history._accounts.update(self._pending)
        self._pending = {}


def add_history_columns(raw: pd.DataFrame) -> pd.DataFrame:
    """A copy of `raw` (one row per session, with `account_id` and `event_ts`) with the `dev_*` columns added.

    Rows are walked in time order with a fresh `AccountHistory`, exactly as the scorer sees a stream, so a row only
    ever meets the sessions of its account that came before it. The order of the rows in `raw` does not matter."""
    records = raw.to_dict("records")
    order = sorted(range(len(records)), key=lambda i: (F.parse_ts(records[i].get("event_ts")) or _LAST, i))
    history = AccountHistory()
    out = np.full((len(records), _K), np.nan)
    for i in order:
        deviation, _ = history.observe(records[i].get("account_id"), history_values(F.featurize_row(records[i])))
        out[i] = [deviation[c] for c in COLUMNS]
    result = raw.copy()
    for j, col in enumerate(COLUMNS):
        result[col] = out[:, j]
    return result
