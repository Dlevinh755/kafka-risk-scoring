"""Raw session record -> model features.

One code path for training and serving: the same `FeatureBuilder` is the first step of the saved
sklearn pipeline, so a record is turned into features identically in both places.

Parsing never raises. A value that cannot be read becomes NaN (never 0) and `find_issues` reports it,
so one broken field degrades a score instead of killing the stream.
"""
from __future__ import annotations

import json
import math
import re
from datetime import timezone
from datetime import datetime
from typing import Any, Mapping

import numpy as np
import pandas as pd
from sklearn.base import BaseEstimator, TransformerMixin
from sklearn.compose import ColumnTransformer
from sklearn.impute import SimpleImputer
from sklearn.linear_model import LogisticRegression
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler

NAN = float("nan")
EPS = 1e-6  # keeps log() finite for values at 0

# --- raw columns -------------------------------------------------------------------------------
LOG_COLS = ["handshake_ms", "session_duration_s"]  # right-skewed, so the model sees their logarithm
PLAIN_NUM_COLS = ["retry_count", "sensor_consistency", "visible_network_count"]
OPTIONAL_COLS = {"sensor_consistency"}  # empty is normal for this one (about 4% in train)
CAT_COLS = ["connection_type", "os_family", "app_build_channel"]
PERMISSION_VOCAB = ["accounts", "camera", "contacts", "loc.coarse", "loc.fine",
                    "net.state", "phone.state", "sms", "storage.read", "wifi.state"]

# Columns that are parsed so that ablations can add them back, but that the shipped model does not use: EDA section 12 shows
# that step_ratio is a function of handshake_ms and session_duration_s, and that the others add nothing.
EXTRA_LOG_COLS = ["scan_duration_ms", "step_ratio"]
EXTRA_PLAIN_COLS = ["ram_used_ratio", "battery_level"]

# Per-account history (see history.py): for each of these features, the model can see how far this session is from the
# mean of the account's earlier sessions. The values `dev_<feature>` are added to the record by the history step, not parsed here.
HISTORY_FEATURES = ["sensor_consistency", "log_handshake_ms", "retry_count", "n_sensors", "mean_var", "min_var", "n_perms"]

# --- feature groups (so an ablation can switch a group on or off) ---------------------------------
GROUPS: dict[str, list[str]] = {
    "numeric": [f"log_{c}" for c in LOG_COLS] + PLAIN_NUM_COLS,
    "numeric_extra": [f"log_{c}" for c in EXTRA_LOG_COLS] + EXTRA_PLAIN_COLS,
    "payload": ["n_sensors", "mean_var", "min_var"],
    "perms_count": ["n_perms"],
    "perms_flags": [f"perm_{p}" for p in PERMISSION_VOCAB],
    "time": ["hour_sin", "hour_cos", "is_weekend"],
    "history": [f"dev_{c}" for c in HISTORY_FEATURES],
    "ua_version": ["ua_major"],
    "categorical": CAT_COLS,
}
CATEGORICAL_FEATURES = set(CAT_COLS) | {"ua_major"}
DEFAULT_GROUPS = ("numeric", "payload", "perms_count", "time", "history")
ORIGINAL_GROUPS = ("numeric", "numeric_extra", "payload", "perms_count", "time", "categorical")  # the first 19-feature set, no history

NUMERIC_RAW_COLS = LOG_COLS + PLAIN_NUM_COLS  # the raw numeric columns the shipped model reads


def feature_columns(groups=DEFAULT_GROUPS) -> list[str]:
    unknown = set(groups) - set(GROUPS)
    if unknown:
        raise ValueError(f"unknown feature group(s): {sorted(unknown)}")
    return [c for g in GROUPS if g in groups for c in GROUPS[g]]


# --- parsing primitives ----------------------------------------------------------------------------
def is_blank(v: Any) -> bool:
    return v is None or (isinstance(v, float) and math.isnan(v)) or (isinstance(v, str) and v.strip() == "")


def to_float(v: Any) -> float:
    """Number, or NaN when blank, not a number ('N/A', '-', 'abc') or not finite."""
    if is_blank(v):
        return NAN
    try:
        x = float(v)
    except (TypeError, ValueError):
        return NAN
    return x if math.isfinite(x) else NAN


def parse_ts(v: Any) -> datetime | None:
    """ISO 8601 timestamp as an aware UTC datetime, or None."""
    if is_blank(v):
        return None
    try:
        dt = datetime.fromisoformat(str(v).strip().replace("Z", "+00:00"))
    except ValueError:
        return None
    return dt.astimezone(timezone.utc) if dt.tzinfo else dt.replace(tzinfo=timezone.utc)


def parse_payload(v: Any) -> dict[str, float] | None:
    """Summarise the sensor JSON, or None when it is blank, truncated or has an unexpected shape."""
    if is_blank(v):
        return None
    try:
        d = json.loads(v) if isinstance(v, str) else v
    except ValueError:
        return None
    if not isinstance(d, dict):
        return None
    variances = []
    for stats in d.values():
        var = to_float(stats.get("var")) if isinstance(stats, dict) else NAN
        if math.isnan(var):
            return None
        variances.append(var)
    return {"n_sensors": float(len(d)),
            "mean_var": float(np.mean(variances)) if variances else NAN,
            "min_var": float(min(variances)) if variances else NAN}


def parse_permissions(v: Any) -> list[str] | None:
    """Sorted, lower-cased, de-duplicated permission names, or None when the field is blank."""
    if is_blank(v):
        return None
    return sorted({t.strip().lower() for t in str(v).split(";") if t.strip()})


# The client string comes in three spellings of the same information.
_UA_PATTERNS = [
    re.compile(r"^(?P<os>os_[a-z])\s+gcapp\s+v(?P<ver>\d+\.\d+\.\d+)\s+\[(?P<chan>[a-z]+)\]$", re.I),
    re.compile(r"^gcapp-(?P<ver>\d+\.\d+\.\d+)-(?P<chan>[a-z]+)\s+(?P<os>os_[a-z])$", re.I),
    re.compile(r"^gcapp/(?P<ver>\d+\.\d+\.\d+)\s+\((?P<os>os_[a-z]);\s*build=(?P<chan>[a-z]+)\)$", re.I),
]


def parse_ua(v: Any) -> dict[str, Any] | None:
    """Canonical {ua_os, ua_channel, ua_major, ua_version}, or None for an unrecognised format."""
    if is_blank(v):
        return None
    s = " ".join(str(v).split())
    for pattern in _UA_PATTERNS:
        m = pattern.match(s)
        if m:
            return {"ua_os": m["os"].lower(), "ua_channel": m["chan"].lower(),
                    "ua_major": int(m["ver"].split(".")[0]), "ua_version": m["ver"]}
    return None


def normalize_category(v: Any) -> Any:
    return NAN if is_blank(v) else str(v).strip().lower()


# --- one record -> feature values -----------------------------------------------------------------------
def featurize_row(rec: Mapping[str, Any]) -> dict[str, Any]:
    f: dict[str, Any] = {}
    for c in LOG_COLS + EXTRA_LOG_COLS:
        x = to_float(rec.get(c))
        f[f"log_{c}"] = NAN if math.isnan(x) else math.log(max(x, 0.0) + EPS)
    for c in PLAIN_NUM_COLS + EXTRA_PLAIN_COLS:
        f[c] = to_float(rec.get(c))

    payload = parse_payload(rec.get("sensor_payload")) or {}
    for k in GROUPS["payload"]:
        f[k] = payload.get(k, NAN)  # unreadable payload -> NaN, not "0 sensors"

    perms = parse_permissions(rec.get("granted_permissions"))
    f["n_perms"] = NAN if perms is None else float(len(perms))
    for p in PERMISSION_VOCAB:
        f[f"perm_{p}"] = NAN if perms is None else float(p in perms)

    ts = parse_ts(rec.get("event_ts"))
    if ts is None:
        f["hour_sin"] = f["hour_cos"] = f["is_weekend"] = NAN
    else:
        hour = ts.hour + ts.minute / 60
        f["hour_sin"], f["hour_cos"] = math.sin(2 * math.pi * hour / 24), math.cos(2 * math.pi * hour / 24)
        f["is_weekend"] = float(ts.weekday() >= 5)

    for c in HISTORY_FEATURES:  # filled in by the history step; NaN when the record has no history (first session, no account)
        f[f"dev_{c}"] = to_float(rec.get(f"dev_{c}"))

    ua = parse_ua(rec.get("client_ua"))
    f["ua_major"] = f"v{ua['ua_major']}" if ua else NAN
    for c in CAT_COLS:
        f[c] = normalize_category(rec.get(c))
    return f


def find_issues(rec: Mapping[str, Any]) -> list[str]:
    """Why this record is degraded: fields the model uses that are missing or unreadable.

    `client_ua` is checked too although it is not a model input: an unrecognised client string is a sign of a damaged record."""
    issues = []

    def check(col: str, blank_ok: bool = False, unreadable: str = "unreadable", is_readable=lambda v: True):
        v = rec.get(col)
        if is_blank(v):
            if not blank_ok:
                issues.append(f"{col}: missing")
        elif not is_readable(v):
            issues.append(f"{col}: {unreadable}")

    check("event_ts", unreadable="unparseable", is_readable=lambda v: parse_ts(v) is not None)
    check("sensor_payload", unreadable="invalid JSON", is_readable=lambda v: parse_payload(v) is not None)
    check("granted_permissions")
    check("client_ua", unreadable="format not recognised", is_readable=lambda v: parse_ua(v) is not None)
    for c in NUMERIC_RAW_COLS:
        check(c, blank_ok=c in OPTIONAL_COLS, unreadable="not a number", is_readable=lambda v: not math.isnan(to_float(v)))
    return issues


# --- sklearn pieces -----------------------------------------------------------------------------------------
class FeatureBuilder(BaseEstimator, TransformerMixin):
    """Raw columns (as text or numbers) -> feature table. Stateless: nothing is learned from the data."""

    def __init__(self, groups=DEFAULT_GROUPS):
        self.groups = groups

    def fit(self, X, y=None):
        feature_columns(self.groups)  # fail early on a typo in a group name
        return self

    def transform(self, X: pd.DataFrame) -> pd.DataFrame:
        rows = [featurize_row(r) for r in X.to_dict("records")]
        return pd.DataFrame(rows, index=X.index, columns=feature_columns(self.groups))


def make_pipeline(groups=DEFAULT_GROUPS, class_weight=None, C=1.0, seed=0) -> Pipeline:
    """FeatureBuilder -> impute/scale/one-hot -> logistic regression, saved and served as one object."""
    cols = feature_columns(groups)
    cat = [c for c in cols if c in CATEGORICAL_FEATURES]
    num = [c for c in cols if c not in CATEGORICAL_FEATURES]
    parts = [("num", Pipeline([("impute", SimpleImputer(strategy="median", add_indicator=True)),
                               ("scale", StandardScaler())]), num)]
    if cat:
        parts.append(("cat", Pipeline([("impute", SimpleImputer(strategy="constant", fill_value="missing")),
                                       ("onehot", OneHotEncoder(handle_unknown="ignore"))]), cat))
    return Pipeline([
        ("features", FeatureBuilder(groups)),
        ("prep", ColumnTransformer(parts)),
        ("clf", LogisticRegression(C=C, class_weight=class_weight, max_iter=1000, random_state=seed)),
    ])


def read_raw_csv(path) -> pd.DataFrame:
    """Read a sessions CSV with every cell kept as text, exactly what a streamed record looks like."""
    return pd.read_csv(path, dtype=str, keep_default_na=False)
