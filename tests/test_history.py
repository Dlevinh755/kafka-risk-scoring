"""Per-account history: the running mean, its edge cases, the batch transaction, and the match with a pandas reference."""
import json
import math

import numpy as np
import pandas as pd
import pytest

from src import features as F
from src import history as H

NAN = float("nan")


def values(**kw):
    """History values for one session; every feature not given is missing."""
    return {c: kw.get(c, NAN) for c in F.HISTORY_FEATURES}


def dev(d, name):
    return d[f"dev_{name}"]


def same(a, b):
    """Two (deviations, n_past) results are equal, missing values included."""
    return a[1] == b[1] and a[0] == pytest.approx(b[0], nan_ok=True)


# ---------------------------------------------------------------- the running mean


def test_the_first_session_of_an_account_has_no_history():
    h = H.AccountHistory()
    d, n_past = h.observe("a1", values(retry_count=3.0))
    assert n_past == 0 and all(math.isnan(v) for v in d.values())


def test_a_session_is_compared_with_the_mean_of_the_earlier_ones():
    h = H.AccountHistory()
    h.observe("a1", values(retry_count=2.0))
    h.observe("a1", values(retry_count=4.0))
    d, n_past = h.observe("a1", values(retry_count=9.0))
    assert n_past == 2 and dev(d, "retry_count") == pytest.approx(9.0 - 3.0)


def test_accounts_do_not_see_each_other():
    h = H.AccountHistory()
    h.observe("a1", values(retry_count=100.0))
    d, n_past = h.observe("a2", values(retry_count=1.0))
    assert n_past == 0 and math.isnan(dev(d, "retry_count"))
    assert h.n_past("a1") == 1 and h.n_past("a2") == 1 and len(h) == 2


def test_a_missing_value_gives_no_deviation_and_is_not_counted_as_zero():
    h = H.AccountHistory()
    h.observe("a1", values(retry_count=2.0, n_perms=4.0))
    d, _ = h.observe("a1", values(retry_count=NAN, n_perms=6.0))
    assert math.isnan(dev(d, "retry_count")) and dev(d, "n_perms") == pytest.approx(2.0)
    d, n_past = h.observe("a1", values(retry_count=5.0, n_perms=4.0))
    assert n_past == 2                                                    # the session with a missing value still counts as seen
    assert dev(d, "retry_count") == pytest.approx(5.0 - 2.0)              # the mean is of the readable values only: just 2.0
    assert dev(d, "n_perms") == pytest.approx(4.0 - 5.0)


@pytest.mark.parametrize("account", [None, "", "   ", float("nan")])
def test_a_record_without_an_account_has_no_history_and_leaves_no_trace(account):
    h = H.AccountHistory()
    d, n_past = h.observe(account, values(retry_count=2.0))
    assert n_past == 0 and math.isnan(dev(d, "retry_count")) and len(h) == 0


def test_the_account_key_ignores_surrounding_spaces():
    h = H.AccountHistory()
    h.observe(" a1 ", values(retry_count=2.0))
    assert h.n_past("a1") == 1


# ---------------------------------------------------------------- the batch transaction


def test_a_record_in_a_batch_sees_the_earlier_records_of_the_same_batch():
    h = H.AccountHistory()
    tx = h.transaction()
    tx.observe("a1", values(retry_count=2.0))
    d, n_past = tx.observe("a1", values(retry_count=6.0))
    assert n_past == 1 and dev(d, "retry_count") == pytest.approx(4.0)


def test_a_transaction_that_is_not_committed_leaves_the_history_untouched():
    h = H.AccountHistory()
    h.observe("a1", values(retry_count=2.0))
    tx = h.transaction()
    tx.observe("a1", values(retry_count=50.0))
    tx.observe("a2", values(retry_count=1.0))
    assert h.n_past("a1") == 1 and h.n_past("a2") == 0                    # nothing reached the history
    d, _ = h.observe("a1", values(retry_count=5.0))                       # the abandoned records left no trace in the mean
    assert dev(d, "retry_count") == pytest.approx(3.0)


def test_a_committed_transaction_equals_the_same_records_one_by_one():
    records = [("a1", values(retry_count=1.0, n_perms=2.0)), ("a2", values(retry_count=7.0)), ("a1", values(retry_count=NAN, n_perms=4.0)),
               ("a1", values(retry_count=3.0, n_perms=9.0)), ("a2", values(retry_count=5.0))]
    one_by_one, batched = H.AccountHistory(), H.AccountHistory()
    expected = [one_by_one.observe(a, v) for a, v in records]
    tx = batched.transaction()
    got = [tx.observe(a, v) for a, v in records]
    tx.commit()
    for (d1, n1), (d2, n2) in zip(expected, got):
        assert n1 == n2 and d1 == pytest.approx(d2, nan_ok=True)
    for a in ("a1", "a2"):                                                # and the history ends up in the same state
        assert same(one_by_one.observe(a, values(retry_count=0.0)), batched.observe(a, values(retry_count=0.0)))


# ---------------------------------------------------------------- the output file keeps what the history needs


def test_values_survive_the_json_round_trip_including_missing_ones():
    v = values(retry_count=2.5, n_perms=4.0)
    text = json.dumps(H.to_json(v))
    assert "NaN" not in text                                              # valid JSON, readable by any tool
    assert H.from_json(json.loads(text)) == pytest.approx(v, nan_ok=True)


@pytest.mark.parametrize("junk", [None, "x", [1, 2], 5])
def test_unreadable_history_in_a_row_gives_nan(junk):
    assert all(math.isnan(v) for v in H.from_json(junk).values())


def test_rebuilding_from_observed_values_gives_the_same_state_as_the_original_pass():
    rows = [("a1", values(retry_count=1.0)), ("a2", values(retry_count=4.0)), ("a1", values(retry_count=3.0))]
    original, rebuilt = H.AccountHistory(), H.AccountHistory()
    for a, v in rows:
        original.observe(a, v)
    for a, v in rows:
        rebuilt.update(a, H.from_json(json.loads(json.dumps(H.to_json(v)))))
    assert same(original.observe("a1", values(retry_count=0.0)), rebuilt.observe("a1", values(retry_count=0.0)))


# ---------------------------------------------------------------- training: one pass over a table


def reference_deviations(raw: pd.DataFrame) -> pd.DataFrame:
    """The same quantity written independently with pandas: value minus the expanding mean of the earlier sessions."""
    feats = F.FeatureBuilder(("numeric", "payload", "perms_count")).transform(raw)
    t = pd.DataFrame({"account": raw["account_id"].to_numpy(), "ts": pd.to_datetime(raw["event_ts"], utc=True).to_numpy(), "pos": np.arange(len(raw))})
    t = pd.concat([t, feats[F.HISTORY_FEATURES].reset_index(drop=True)], axis=1).sort_values(["ts", "pos"])
    out = pd.DataFrame(index=t.index)
    for c in F.HISTORY_FEATURES:
        past = t.groupby("account")[c].transform(lambda s: s.shift(1).expanding().mean())
        out[f"dev_{c}"] = t[c] - past
    return out.sort_index()


def test_training_columns_match_an_independent_pandas_computation(raw_train):
    got = H.add_history_columns(raw_train)[H.COLUMNS].reset_index(drop=True)
    pd.testing.assert_frame_equal(got, reference_deviations(raw_train)[H.COLUMNS], check_dtype=False, atol=1e-9)


def test_every_account_has_exactly_one_session_without_history(raw_train):
    out = H.add_history_columns(raw_train)
    # retry_count is never missing in train, so its deviation is missing exactly where there is no earlier session
    assert out["dev_retry_count"].isna().sum() == raw_train["account_id"].nunique()


def test_the_order_of_the_rows_does_not_change_a_sessions_features(raw_train):
    sample = raw_train.sample(2500, random_state=3)
    a = H.add_history_columns(sample)
    b = H.add_history_columns(sample.sample(frac=1, random_state=9))
    pd.testing.assert_frame_equal(a[H.COLUMNS], b.loc[a.index, H.COLUMNS], check_dtype=False)


def test_the_history_group_reads_the_columns_the_history_step_adds(raw_train):
    sample = H.add_history_columns(raw_train.head(400))
    built = F.FeatureBuilder(("history",)).transform(sample)
    assert list(built.columns) == H.COLUMNS
    pd.testing.assert_frame_equal(built, sample[H.COLUMNS].astype(float), check_dtype=False)
    # without the step the group is simply missing, never an error
    assert F.FeatureBuilder(("history",)).transform(raw_train.head(5)).isna().all().all()


def test_the_shipped_feature_set_contains_the_history_columns():
    assert set(H.COLUMNS) <= set(F.feature_columns())
    assert not set(H.COLUMNS) & set(F.feature_columns(F.ORIGINAL_GROUPS))        # the first 19-feature set had no history
