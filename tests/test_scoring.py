import csv
import json

import numpy as np
import pandas as pd
import pytest

from src import features as F
from src import history as H
from src import summary
from src.output import DEAD_LETTER, SCORED, OutputWriter, read_jsonl
from src.run_local import run
from src.schemas import RawSession
from src.scoring import ModelLoadError, Outcome, Scorer
from src.settings import Settings

BAD_STREAM_ROWS = {
    "h_001175": "event_ts: missing", "h_004034": "event_ts: missing",
    "h_003290": "sensor_payload: invalid JSON", "h_000748": "sensor_payload: invalid JSON",
    "h_002317": "handshake_ms: not a number", "h_001300": "handshake_ms: not a number",
    "h_000386": "retry_count: not a number", "h_003196": "retry_count: not a number",
}


@pytest.fixture
def scorer():
    """A new scorer for every test: it keeps a per-account history, so tests must not share one."""
    return Scorer.load(Settings())


@pytest.fixture(scope="module")
def good_message(raw_stream):
    row = raw_stream[~raw_stream.session_id.isin(BAD_STREAM_ROWS)].iloc[0].to_dict()
    return json.dumps(row).encode()


def message_for(raw_stream, session_id):
    return json.dumps(raw_stream[raw_stream.session_id == session_id].iloc[0].to_dict()).encode()


# ---------------------------------------------------------------- the contract


def test_schema_accepts_a_record_with_only_a_session_id():
    assert RawSession.model_validate({"session_id": " s1 "}).session_id == "s1"


@pytest.mark.parametrize("obj", [{}, {"session_id": ""}, {"session_id": "  "}, {"session_id": ["a"]}, {"session_id": 5},
                                 [1, 2], "text", {"session_id": "s", "handshake_ms": [1, 2]}])
def test_schema_rejects_what_cannot_be_identified_or_is_not_a_single_value(obj):
    with pytest.raises(Exception):
        RawSession.model_validate(obj)


# ---------------------------------------------------------------- scoring one message


def test_a_good_record_is_scored_ok(scorer, good_message):
    out = scorer.handle(good_message)
    assert out.kind == "scored"
    assert out.row["status"] == "ok" and out.row["degraded_reasons"] == []
    assert 0 <= out.row["risk_score"] <= 1 and out.row["model_version"] == scorer.model_version
    assert out.row["is_flagged"] == (out.row["risk_score"] >= scorer.threshold)
    assert set(out.row) == {"session_id", "risk_score", "is_flagged", "status", "degraded_reasons",
                            "model_version", "scored_at", "latency_ms", "account_id", "n_past", "observed"}
    assert set(out.row["observed"]) == set(F.HISTORY_FEATURES)


def test_the_score_equals_the_model_output(scorer, raw_stream, good_message):
    direct = scorer.model.predict_proba(pd.DataFrame([json.loads(good_message)]))[0, 1]
    assert scorer.handle(good_message).row["risk_score"] == pytest.approx(direct, abs=1e-6)


def test_a_payload_sent_as_a_json_object_instead_of_text_is_fine(scorer, good_message):
    msg = json.loads(good_message)
    msg["sensor_payload"] = json.loads(msg["sensor_payload"])
    assert scorer.handle(msg).row["status"] == "ok"


@pytest.mark.parametrize("session_id,reason", BAD_STREAM_ROWS.items())
def test_each_known_bad_stream_record_is_scored_as_degraded_with_its_reason(scorer, raw_stream, session_id, reason):
    out = scorer.handle(message_for(raw_stream, session_id))
    assert out.kind == "scored" and out.row["status"] == "degraded"
    assert out.row["degraded_reasons"] == [reason]
    assert 0 <= out.row["risk_score"] <= 1


def test_good_stream_records_are_not_flagged_as_degraded(scorer, raw_stream):
    good = raw_stream[~raw_stream.session_id.isin(BAD_STREAM_ROWS)].sample(60, random_state=0)
    statuses = {scorer.handle(json.dumps(r).encode()).row["status"] for r in good.to_dict("records")}
    assert statuses == {"ok"}


@pytest.mark.parametrize("payload,expected_id", [
    (b"\xff\xfe not json at all", None),
    (b"[1, 2, 3]", None),
    (b"{}", None),
    (b'{"session_id": ""}', None),
    (b'{"session_id": ["a"]}', None),
    (b'{"session_id": "s9", "handshake_ms": [1, 2]}', "s9"),
])
def test_records_that_break_the_contract_go_to_the_dead_letter(scorer, payload, expected_id):
    out = scorer.handle(payload)
    assert out.kind == "dead_letter" and out.row["reasons"]
    assert out.row.get("session_id") == expected_id
    assert "raw" in out.row


def test_a_failure_while_scoring_becomes_a_dead_letter_not_a_crash():
    class Broken:
        def predict_proba(self, X):
            raise RuntimeError("boom")

    out = Scorer(Broken(), "test", 0.5).handle(b'{"session_id": "s1"}')
    assert out.kind == "dead_letter" and out.session_id == "s1"
    assert "scoring error: RuntimeError: boom" in out.row["reasons"][0]


@pytest.mark.parametrize("payload,expected_reason", [
    (b"[1, 2, 3]", "message is not a JSON object"),
    (b"{}", "session_id: Field required"),
    (b'{"session_id": "s", "handshake_ms": [1, 2]}', "handshake_ms: unsupported value type (expected text or a number)"),
])
def test_dead_letter_reasons_are_short_and_readable(scorer, payload, expected_reason):
    assert scorer.handle(payload).row["reasons"] == [expected_reason]


def test_a_very_large_bad_message_is_truncated_in_the_dead_letter(scorer):
    out = scorer.handle(b"x" * 100_000)
    assert len(out.row["raw"]) <= 1000


# ---------------------------------------------------------------- scoring a batch


def test_a_batch_gives_the_same_outcomes_as_scoring_one_by_one_and_keeps_the_order(scorer, raw_stream):
    bad = raw_stream[raw_stream.session_id.isin(BAD_STREAM_ROWS)].to_dict("records")
    good = raw_stream[~raw_stream.session_id.isin(BAD_STREAM_ROWS)].head(25).to_dict("records")
    payloads = [json.dumps(r).encode() for r in good[:10] + bad + good[10:]]
    payloads[3:3] = [bytes([0xFF]) + b" not json", b'{"account_id": "no session id"}']  # broken records mid-batch

    batch = scorer.handle_many(payloads)
    one_by_one = Scorer.load(Settings())  # its own history, so the comparison is fair
    single = [one_by_one.handle(p) for p in payloads]

    assert len(batch) == len(payloads)
    for b, s in zip(batch, single):
        assert (b.kind, b.session_id) == (s.kind, s.session_id)
        if b.kind == "scored":
            assert b.row["n_past"] == s.row["n_past"] and b.row["observed"] == s.row["observed"]
            assert b.row["status"] == s.row["status"] and b.row["degraded_reasons"] == s.row["degraded_reasons"]
            assert b.row["risk_score"] == pytest.approx(s.row["risk_score"], abs=1e-5)
        else:
            assert b.row["reasons"] == s.row["reasons"]


def test_an_empty_batch_gives_no_outcomes(scorer):
    assert scorer.handle_many([]) == []


class PickyModel:
    """Fails whenever the batch contains the value 'poison', like a record the real model cannot digest."""

    def predict_proba(self, X):
        if (X["handshake_ms"] == "poison").any():
            raise RuntimeError("cannot score this one")
        return np.tile([0.8, 0.2], (len(X), 1))


def test_a_record_that_breaks_the_model_call_costs_only_that_record():
    outcomes = Scorer(PickyModel(), "t", 0.5).handle_many([
        b'{"session_id": "a"}', b'{"session_id": "b", "handshake_ms": "poison"}', b'{"session_id": "c"}'])
    assert [o.kind for o in outcomes] == ["scored", "dead_letter", "scored"]
    assert outcomes[1].session_id == "b" and "cannot score this one" in outcomes[1].row["reasons"][0]
    assert outcomes[0].row["risk_score"] == outcomes[2].row["risk_score"] == 0.2


# ---------------------------------------------------------------- the per-account history


def account_messages(raw_stream, n=30):
    """The first n sessions of the account with most sessions, in stream order (which is time order)."""
    d = raw_stream[~raw_stream.session_id.isin(BAD_STREAM_ROWS) & (raw_stream.event_ts != "")]
    rows = d[d.account_id == d.account_id.value_counts().index[0]].head(n)
    return [json.dumps(r).encode() for r in rows.to_dict("records")]


def test_each_record_is_compared_with_the_earlier_sessions_of_its_account(scorer, raw_stream):
    msgs = account_messages(raw_stream)
    outcomes = [scorer.handle(m) for m in msgs]
    assert [o.row["n_past"] for o in outcomes] == list(range(len(msgs)))
    assert {o.row["account_id"] for o in outcomes} == {json.loads(msgs[0])["account_id"]}
    assert scorer.history.n_past(json.loads(msgs[0])["account_id"]) == len(msgs)


def test_the_score_is_what_the_model_gives_for_the_features_plus_the_deviations(scorer, raw_stream):
    msgs = account_messages(raw_stream, 12)
    got = [scorer.handle(m).row["risk_score"] for m in msgs]
    reference, expected = H.AccountHistory(), []                       # the same thing written out by hand
    for m in msgs:
        rec = json.loads(m)
        deviations, _ = reference.observe(rec["account_id"], H.history_values(F.featurize_row(rec)))
        expected.append(scorer.model.predict_proba(pd.DataFrame([{**rec, **deviations}]))[0, 1])
    assert got == pytest.approx(expected, abs=1e-5)


def test_history_changes_the_score(raw_stream):
    msgs = account_messages(raw_stream)
    alone = Scorer.load(Settings()).handle(msgs[-1]).row["risk_score"]
    warmed = Scorer.load(Settings())
    for m in msgs[:-1]:
        warmed.handle(m)
    assert warmed.handle(msgs[-1]).row["risk_score"] != pytest.approx(alone, abs=1e-6)


def test_a_record_without_an_account_has_no_history(scorer):
    first = scorer.handle(b'{"session_id": "s1", "handshake_ms": "50"}')
    second = scorer.handle(b'{"session_id": "s2", "handshake_ms": "70"}')
    assert first.row["account_id"] is None and (first.row["n_past"], second.row["n_past"]) == (0, 0)
    assert len(scorer.history) == 0


def test_dead_letters_leave_no_trace_in_the_history(scorer):
    out = scorer.handle(b'{"session_id": "x", "account_id": "a1", "handshake_ms": [1, 2]}')
    assert out.kind == "dead_letter" and len(scorer.history) == 0


def test_a_redelivered_session_is_skipped_and_not_counted_twice(scorer, raw_stream):
    msgs = account_messages(raw_stream, 3)
    first = scorer.handle(msgs[0])
    again = scorer.handle(msgs[0], skip={first.session_id})
    assert again.kind == "duplicate" and again.session_id == first.session_id
    assert scorer.handle(msgs[1]).row["n_past"] == 1                     # the redelivery did not count as a second session


def test_a_session_repeated_inside_one_batch_is_counted_once(scorer, raw_stream):
    msgs = account_messages(raw_stream, 3)
    out = scorer.handle_many([msgs[0], msgs[0], msgs[1]])
    assert [o.kind for o in out] == ["scored", "duplicate", "scored"] and out[2].row["n_past"] == 1


def test_a_batch_that_fails_leaves_nothing_half_counted():
    scorer = Scorer(PickyModel(), "t", 0.5)
    out = scorer.handle_many([b'{"session_id": "a", "account_id": "A"}',
                              b'{"session_id": "b", "account_id": "A", "handshake_ms": "poison"}',
                              b'{"session_id": "c", "account_id": "A"}'])
    assert [o.kind for o in out] == ["scored", "dead_letter", "scored"]
    assert (out[0].row["n_past"], out[2].row["n_past"]) == (0, 1)       # the poisoned record was never counted
    assert scorer.history.n_past("A") == 2


def test_scored_rows_are_valid_json_even_for_degraded_records(scorer, raw_stream):
    out = scorer.handle(message_for(raw_stream, "h_002317"))            # handshake_ms is "N/A": its observed value is missing
    assert out.row["status"] == "degraded" and out.row["observed"]["log_handshake_ms"] is None
    json.dumps(out.row, allow_nan=False)                                 # would raise on NaN


def test_a_restart_gives_the_same_scores_as_an_uninterrupted_run(tmp_path, raw_stream):
    """Crash after 12 sessions, restart (history rebuilt from the output file), the last 5 are redelivered: same result."""
    msgs = account_messages(raw_stream, 30)

    def run_all(directory, scorer, batch):
        with OutputWriter(directory) as out:
            for o in scorer.handle_many(batch, skip=out.seen):
                out.write(o)

    run_all(tmp_path / "straight", Scorer.load(Settings()), msgs)

    run_all(tmp_path / "crashed", Scorer.load(Settings()), msgs[:12])
    restarted = Scorer.load(Settings())
    assert restarted.restore_history(read_jsonl(tmp_path / "crashed" / SCORED)) == 12
    run_all(tmp_path / "crashed", restarted, msgs[7:])                   # sessions 7 to 11 arrive a second time

    a = list(read_jsonl(tmp_path / "straight" / SCORED))
    b = list(read_jsonl(tmp_path / "crashed" / SCORED))
    assert [r["session_id"] for r in a] == [r["session_id"] for r in b] and len(b) == 30
    assert [r["n_past"] for r in b] == list(range(30))
    assert [r["risk_score"] for r in b] == pytest.approx([r["risk_score"] for r in a], abs=1e-9)


def test_serving_gives_the_same_scores_as_the_training_path_on_the_real_stream(scorer, raw_stream):
    """Streaming the file through the scorer in batches equals one pass of add_history_columns followed by the model."""
    stream = raw_stream[raw_stream.event_ts != ""].reset_index(drop=True)  # a record without a timestamp has no place in a time-ordered pass
    payloads = [json.dumps(r).encode() for r in stream.to_dict("records")]
    served = {}
    for start in range(0, len(payloads), 50):
        for o in scorer.handle_many(payloads[start:start + 50]):
            served[o.session_id] = o.row["risk_score"]
    offline = scorer.model.predict_proba(H.add_history_columns(stream))[:, 1]
    assert len(served) == len(stream)
    assert [served[sid] for sid in stream.session_id] == pytest.approx(list(offline), abs=1e-5)


def test_restoring_from_rows_without_history_data_counts_nothing(scorer):
    assert scorer.restore_history([{"session_id": "a", "risk_score": 0.1}, {"session_id": "b", "account_id": "A"}]) == 0
    assert len(scorer.history) == 0


def test_a_model_trained_with_other_history_features_is_refused(tmp_path):
    meta = json.loads(Settings().model_meta_path.read_text(encoding="utf-8"))
    meta["history_features"] = ["something_else"]
    path = tmp_path / "meta.json"
    path.write_text(json.dumps(meta), encoding="utf-8")
    with pytest.raises(ModelLoadError, match="history features"):
        Scorer.load(Settings(model_meta_path=path))


# ---------------------------------------------------------------- loading the model


def test_a_missing_model_stops_with_a_message_naming_the_file(tmp_path):
    with pytest.raises(ModelLoadError, match="nope.joblib"):
        Scorer.load(Settings(model_path=tmp_path / "nope.joblib"))


def test_a_corrupt_model_file_stops_with_a_clear_message(tmp_path):
    bad = tmp_path / "model.joblib"
    bad.write_bytes(b"this is not a pickle")
    with pytest.raises(ModelLoadError, match="cannot load the model"):
        Scorer.load(Settings(model_path=bad))


def test_a_model_from_a_different_library_version_is_refused(tmp_path):
    meta = json.loads(Settings().model_meta_path.read_text(encoding="utf-8"))
    meta["libraries"]["scikit-learn"] = "0.0.1"
    path = tmp_path / "meta.json"
    path.write_text(json.dumps(meta), encoding="utf-8")
    with pytest.raises(ModelLoadError, match=r"scikit-learn 0\.0\.1 \(trained\)"):
        Scorer.load(Settings(model_meta_path=path))


def test_a_missing_metadata_file_stops_with_a_clear_message(tmp_path):
    with pytest.raises(ModelLoadError, match="metadata"):
        Scorer.load(Settings(model_meta_path=tmp_path / "gone.json"))


def test_the_flag_threshold_can_be_overridden_by_configuration():
    assert Scorer.load(Settings(risk_threshold=0.9)).threshold == 0.9


# ---------------------------------------------------------------- the output files


def scored(sid, score=0.1):
    return Outcome("scored", {"session_id": sid, "risk_score": score, "is_flagged": False, "status": "ok",
                              "degraded_reasons": [], "model_version": "t", "scored_at": "2026-01-01T00:00:00.000+00:00",
                              "latency_ms": 1.0})


def test_writing_the_same_session_twice_keeps_one_line(tmp_path):
    with OutputWriter(tmp_path) as out:
        assert out.write(scored("a")) is True
        assert out.write(scored("a")) is False
    assert [r["session_id"] for r in read_jsonl(tmp_path / SCORED)] == ["a"]


def test_after_a_restart_sessions_already_written_are_skipped(tmp_path):
    with OutputWriter(tmp_path) as out:
        out.write(scored("a"))
    with OutputWriter(tmp_path) as out:
        assert out.write(scored("a")) is False
        assert out.write(scored("b")) is True
    assert [r["session_id"] for r in read_jsonl(tmp_path / SCORED)] == ["a", "b"]


def test_a_half_written_last_line_does_not_corrupt_the_next_record(tmp_path):
    with OutputWriter(tmp_path) as out:
        out.write(scored("a"))
    with (tmp_path / SCORED).open("a", encoding="utf-8") as f:
        f.write('{"session_id": "half')  # the process died in the middle of a write
    with OutputWriter(tmp_path) as out:
        out.write(scored("b"))
    assert [r["session_id"] for r in read_jsonl(tmp_path / SCORED)] == ["a", "b"]


def test_a_duplicate_outcome_is_never_written(tmp_path):
    with OutputWriter(tmp_path, clean=True) as out:
        assert out.write(Outcome("duplicate", {"session_id": "a"})) is False
    assert not list(read_jsonl(tmp_path / SCORED)) and not list(read_jsonl(tmp_path / DEAD_LETTER))


def test_dead_letters_are_written_to_their_own_file(tmp_path):
    with OutputWriter(tmp_path, clean=True) as out:
        out.write(Outcome("dead_letter", {"reasons": ["x"], "raw": "y"}))
    assert list(read_jsonl(tmp_path / DEAD_LETTER)) == [{"reasons": ["x"], "raw": "y"}]
    assert not list(read_jsonl(tmp_path / SCORED))


# ---------------------------------------------------------------- the completeness check


def write_stream(path, ids):
    with path.open("w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(["session_id"])
        w.writerows([[i] for i in ids])


def test_summary_passes_when_every_stream_record_has_one_result(tmp_path):
    write_stream(tmp_path / "s.csv", ["a", "b", "c"])
    with OutputWriter(tmp_path / "out") as out:
        out.write(scored("a")); out.write(scored("b"))
        out.write(Outcome("dead_letter", {"session_id": "c", "reasons": ["x"], "raw": ""}))
    result = summary.compute(tmp_path / "out", tmp_path / "s.csv")
    assert result["passed"] and (result["ok"], result["dead_letter"]) == (2, 1)
    assert "PASS" in summary.format_report(result)


def test_summary_fails_and_names_what_is_missing_or_duplicated(tmp_path):
    write_stream(tmp_path / "s.csv", ["a", "b", "c"])
    (tmp_path / "out").mkdir()
    with (tmp_path / "out" / SCORED).open("w", encoding="utf-8") as f:
        for sid in ["a", "a"]:
            f.write(json.dumps(scored(sid).row) + "\n")
    result = summary.compute(tmp_path / "out", tmp_path / "s.csv")
    assert not result["passed"] and result["missing"] == ["b", "c"] and result["duplicates"] == ["a"]
    assert "FAIL" in summary.format_report(result)


def test_summary_fails_on_a_score_outside_zero_to_one(tmp_path):
    write_stream(tmp_path / "s.csv", ["a"])
    with OutputWriter(tmp_path / "out") as out:
        out.write(scored("a", score=1.5))
    assert not summary.compute(tmp_path / "out", tmp_path / "s.csv")["passed"]


# ---------------------------------------------------------------- the whole local pipeline


def test_run_local_survives_bad_records_and_accounts_for_every_one(tmp_path, scorer, raw_stream):
    """A small stream with the 8 known bad rows, a row with no session_id and a short row: nothing stops the run."""
    rows = raw_stream[raw_stream.session_id.isin(BAD_STREAM_ROWS)].to_dict("records")
    rows += raw_stream[~raw_stream.session_id.isin(BAD_STREAM_ROWS)].head(40).to_dict("records")
    rows.append({**rows[-1], "session_id": ""})  # cannot be identified
    csv_path = tmp_path / "stream.csv"
    with csv_path.open("w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=list(raw_stream.columns))
        w.writeheader()
        w.writerows(rows)
        f.write("h_short,acct_1\n")  # a row with most columns missing

    result = run(Settings(stream_csv=csv_path, output_dir=tmp_path / "out", progress_interval_s=1000), scorer)

    assert result["stream_records"] == 49  # 8 bad + 40 good + the short row; the blank id cannot be counted
    assert result["degraded"] == 9         # the 8 known bad rows and the short row
    assert result["dead_letter"] == 1      # the blank session_id
    assert result["passed"]
