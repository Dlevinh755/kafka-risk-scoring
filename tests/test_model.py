import json
import math
import platform

import joblib
import numpy as np
import pandas as pd
import pytest
import sklearn

from src import features as F
from src import train as T


@pytest.fixture(scope="module")
def model():
    return joblib.load(T.MODELS_DIR / "model.joblib")


@pytest.fixture(scope="module")
def meta():
    return json.loads((T.MODELS_DIR / "model_meta.json").read_text(encoding="utf-8"))


# ---------------------------------------------------------------- metrics helpers


def test_recall_at_precision_picks_the_lowest_score_that_keeps_precision():
    y = np.array([0, 0, 1, 1, 0, 1])
    p = np.array([0.1, 0.2, 0.9, 0.8, 0.6, 0.3])
    recall, threshold = T.recall_at_precision(y, p, target=0.8)
    assert recall == pytest.approx(2 / 3) and threshold == pytest.approx(0.8)


def test_recall_at_precision_when_the_target_is_unreachable():
    recall, threshold = T.recall_at_precision(np.array([0, 1]), np.array([0.9, 0.1]), target=0.8)
    assert recall == 0.0 and math.isnan(threshold)


def test_account_bootstrap_resamples_whole_accounts():
    rng = np.random.default_rng(0)
    accounts = np.repeat(np.arange(40), 25)
    y = (rng.random(len(accounts)) < 0.2).astype(int)
    p = np.clip(y * 0.5 + rng.random(len(y)) * 0.5, 0, 1)
    ci = T.account_bootstrap(y, p, accounts, n=50)
    assert set(ci) == {"roc_auc", "pr_auc", "recall_at_precision"}
    assert all(lo <= hi for lo, hi in ci.values())


# ---------------------------------------------------------------- the saved artifact


def test_metadata_matches_the_environment_that_will_load_the_model(meta):
    # If this fails the pickle may not load or may behave differently: retrain with `python -m src.train`.
    assert meta["libraries"]["scikit-learn"] == sklearn.__version__
    assert meta["python"].rsplit(".", 1)[0] == platform.python_version().rsplit(".", 1)[0]


def test_metadata_describes_the_model(meta):
    assert meta["features"] == F.feature_columns(tuple(meta["feature_groups"]))
    assert 0 < meta["threshold"] < 1
    assert meta["training"]["rows"] > 0 and meta["model_version"]


def test_serving_one_record_gives_the_same_score_as_scoring_a_batch(model, raw_train):
    """Train/serve parity: a record scored alone (as the stream does) equals the same record inside a batch."""
    sample = raw_train.drop(columns=["label"]).sample(30, random_state=3)
    batch = model.predict_proba(sample)[:, 1]
    for i, (idx, row) in enumerate(sample.iterrows()):
        single = model.predict_proba(pd.DataFrame([row.to_dict()]))[:, 1][0]
        assert single == pytest.approx(batch[i], abs=1e-12), idx


def test_every_stream_record_gets_a_valid_score_including_the_bad_ones(model, raw_stream):
    scores = model.predict_proba(raw_stream)[:, 1]
    assert len(scores) == len(raw_stream) and np.isfinite(scores).all() and ((scores >= 0) & (scores <= 1)).all()
