import math

import numpy as np
import pandas as pd
import pytest

from src import features as F
from src import history as H

# ---------------------------------------------------------------- parsing primitives


@pytest.mark.parametrize("value,expected", [("1.5", 1.5), (3, 3.0), (" 7 ", 7.0), ("0", 0.0)])
def test_to_float_reads_numbers(value, expected):
    assert F.to_float(value) == expected


@pytest.mark.parametrize("value", ["", "  ", None, "N/A", "-", "abc", "nan", "inf", float("nan"), float("inf")])
def test_to_float_returns_nan_for_anything_unreadable(value):
    assert math.isnan(F.to_float(value))


def test_parse_ts_reads_utc_and_converts_offsets():
    assert F.parse_ts("2026-09-06T07:41:53.574553Z").hour == 7
    assert F.parse_ts("2026-09-06T07:41:53+02:00").hour == 5  # converted to UTC
    assert F.parse_ts("2026-09-06T07:41:53").hour == 7        # no zone: assumed UTC


@pytest.mark.parametrize("value", ["", None, "yesterday", "2026-13-45T00:00:00Z"])
def test_parse_ts_returns_none_for_unreadable(value):
    assert F.parse_ts(value) is None


def test_parse_payload_summarises_sensors():
    p = F.parse_payload('{"gyro":{"mean":1.6,"var":1.0,"n":50},"prox":{"mean":-0.6,"var":3.0,"n":17}}')
    assert p == {"n_sensors": 2.0, "mean_var": 2.0, "min_var": 1.0}


@pytest.mark.parametrize("value", ['{"gyro":{"mean":1.6,"var":1.0,"n":5', "", None, "[1, 2]", '{"gyro": 5}', '{"gyro":{"mean":1}}'])
def test_parse_payload_returns_none_for_truncated_or_odd_shapes(value):
    assert F.parse_payload(value) is None


def test_parse_payload_empty_object_is_zero_sensors_not_unreadable():
    p = F.parse_payload("{}")
    assert p["n_sensors"] == 0 and math.isnan(p["mean_var"])


def test_parse_permissions_normalises_and_dedupes():
    assert F.parse_permissions("sms;camera; SMS ;") == ["camera", "sms"]
    assert F.parse_permissions("") is None and F.parse_permissions(None) is None


def test_parse_ua_gives_one_canonical_form_for_all_three_spellings():
    canonical = {"ua_os": "os_b", "ua_channel": "stable", "ua_major": 3, "ua_version": "3.8.3"}
    for ua in ["OS_B GCApp v3.8.3 [stable]", "gcapp-3.8.3-STABLE os_b", "GCApp/3.8.3 (os_b; build=stable)",
               "  os_b   gcapp  v3.8.3  [STABLE] "]:
        assert F.parse_ua(ua) == canonical


@pytest.mark.parametrize("value", ["", None, "Mozilla/5.0", "GCApp 3.8"])
def test_parse_ua_returns_none_for_unknown_formats(value):
    assert F.parse_ua(value) is None


# ---------------------------------------------------------------- one record


def good_record(**overrides):
    rec = {
        "event_ts": "2026-09-06T07:41:53.574553Z",
        "sensor_payload": '{"gyro":{"mean":1.6,"var":1.0,"n":50},"prox":{"mean":-0.6,"var":3.0,"n":17}}',
        "granted_permissions": "sms;storage.read;wifi.state", "client_ua": "GCApp/3.1.1 (os_c; build=stable)",
        "handshake_ms": "39.99", "retry_count": "2", "sensor_consistency": "0.6", "session_duration_s": "149.12",
        "scan_duration_ms": "431.06", "visible_network_count": "5", "battery_level": "0.5",
        "ram_used_ratio": "0.497", "step_ratio": "0.00027",
        "connection_type": "WiFi ", "os_family": "os_c", "app_build_channel": "stable",
    }
    rec.update(overrides)
    return rec


def test_a_good_record_has_no_issues_and_no_missing_features():
    rec = good_record()
    assert F.find_issues(rec) == []
    f = F.featurize_row(rec)
    # the dev_* history columns are filled in by the history step (history.py), so a record on its own has none
    assert not [k for k, v in f.items() if isinstance(v, float) and math.isnan(v) and not k.startswith("dev_")]
    assert f["n_sensors"] == 2 and f["n_perms"] == 3 and f["connection_type"] == "wifi"


def test_truncated_payload_is_missing_not_zero_sensors():
    rec = good_record(sensor_payload='{"baro":{"mean":-1.05,"var":1.275,"n":28},"rot":{"mean":1.68')
    f = F.featurize_row(rec)
    assert math.isnan(f["n_sensors"]) and math.isnan(f["mean_var"])
    assert F.find_issues(rec) == ["sensor_payload: invalid JSON"]


def test_each_known_kind_of_bad_value_becomes_nan_and_a_reason():
    cases = [
        ({"event_ts": ""}, "hour_sin", "event_ts: missing"),
        ({"event_ts": "not a date"}, "hour_sin", "event_ts: unparseable"),
        ({"handshake_ms": "N/A"}, "log_handshake_ms", "handshake_ms: not a number"),
        ({"retry_count": "-"}, "retry_count", "retry_count: not a number"),
        ({"granted_permissions": ""}, "n_perms", "granted_permissions: missing"),
    ]
    for override, feature, reason in cases:
        rec = good_record(**override)
        assert math.isnan(F.featurize_row(rec)[feature]), override
        assert F.find_issues(rec) == [reason], override


def test_empty_optional_columns_are_normal_but_text_in_them_is_not():
    assert F.find_issues(good_record(sensor_consistency="")) == []
    assert F.find_issues(good_record(visible_network_count="low")) == ["visible_network_count: not a number"]


def test_columns_the_model_does_not_use_never_make_a_record_degraded():
    assert F.find_issues(good_record(battery_level="low", step_ratio="-", connection_type="", os_family="")) == []


def test_a_record_with_missing_keys_does_not_raise():
    f = F.featurize_row({})
    assert set(F.feature_columns(("numeric", "numeric_extra", "payload", "perms_count", "perms_flags", "time", "ua_version", "categorical"))) <= set(f)
    assert len(F.find_issues({})) > 5


# ---------------------------------------------------------------- the feature table


def test_unknown_group_is_rejected():
    with pytest.raises(ValueError):
        F.feature_columns(("numeric", "nope"))


def test_groups_select_columns():
    assert F.feature_columns(("payload",)) == ["n_sensors", "mean_var", "min_var"]
    assert "ua_major" not in F.feature_columns(F.DEFAULT_GROUPS)
    assert "ua_major" in F.feature_columns(F.DEFAULT_GROUPS + ("ua_version",))


def test_builder_on_real_training_data(raw_train):
    out = F.FeatureBuilder().transform(H.add_history_columns(raw_train))
    assert list(out.columns) == F.feature_columns() and len(out) == len(raw_train)
    # Missing in the training data: the one optional column, and the history columns of each account's first session.
    assert set(out.columns[out.isna().any()]) == {"sensor_consistency"} | set(H.COLUMNS)
    # The columns of the first 19-feature set can still be rebuilt for ablations (battery_level is missing there too).
    original = F.FeatureBuilder(F.ORIGINAL_GROUPS).transform(raw_train)
    assert original.shape[1] == 19 and set(original.columns[original.isna().any()]) == {"sensor_consistency", "battery_level"}


def test_a_record_gives_the_same_features_alone_or_inside_a_batch(raw_train):
    sample = raw_train.sample(25, random_state=1)
    batch = F.FeatureBuilder().transform(sample)
    for i in sample.index:
        single = F.FeatureBuilder().transform(raw_train.loc[[i]])
        pd.testing.assert_frame_equal(single, batch.loc[[i]], check_dtype=False)


def test_empty_input_gives_an_empty_table():
    out = F.FeatureBuilder().transform(pd.DataFrame({"session_id": []}))
    assert out.empty and list(out.columns) == F.feature_columns()


# ---------------------------------------------------------------- the real files


def test_training_data_has_no_issues(raw_train):
    flagged = [r["session_id"] for r in raw_train.to_dict("records") if F.find_issues(r)]
    assert flagged == []


def test_exactly_the_eight_known_bad_stream_records_are_flagged(raw_stream):
    flagged = {r["session_id"]: F.find_issues(r) for r in raw_stream.to_dict("records") if F.find_issues(r)}
    assert flagged == {
        "h_001175": ["event_ts: missing"], "h_004034": ["event_ts: missing"],
        "h_003290": ["sensor_payload: invalid JSON"], "h_000748": ["sensor_payload: invalid JSON"],
        "h_002317": ["handshake_ms: not a number"], "h_001300": ["handshake_ms: not a number"],
        "h_000386": ["retry_count: not a number"], "h_003196": ["retry_count: not a number"],
    }


def test_pipeline_scores_every_stream_record_including_the_bad_ones(raw_train, raw_stream):
    train, stream = H.add_history_columns(raw_train), H.add_history_columns(raw_stream)   # the history step comes before the model
    model = F.make_pipeline()
    model.fit(train, raw_train["label"].astype(int))
    p = model.predict_proba(stream)[:, 1]
    assert len(p) == len(raw_stream) and not np.isnan(p).any() and ((p >= 0) & (p <= 1)).all()
    # sanity only, not a quality claim: the model separates the training labels well above chance
    train_p = model.predict_proba(train)[:, 1]
    from sklearn.metrics import roc_auc_score
    assert roc_auc_score(raw_train["label"].astype(int), train_p) > 0.8
